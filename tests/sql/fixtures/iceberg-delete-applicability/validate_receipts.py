#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

"""Validate independent generation, planning, and row-read receipts.

Anomaly success/failure is an observation, never an expectation inferred from
writer behavior. Every planned task retains its original delete-list order and
multiplicity. The exported bytes permit another reader to reproduce the input.
"""

import argparse
import base64
import collections
import hashlib
import json
import pathlib
import re
from typing import Optional


def row_bag(rows: list) -> collections.Counter:
    return collections.Counter(json.dumps(row, separators=(",", ":"), sort_keys=True) for row in rows)


LINEAGE_PHASES = {
    "mixed": {"manifest_mixed"},
    "historical": {"manifest_old_bucket", "manifest_promoted_identity"},
    "historical-check": {"manifest_old_bucket", "manifest_promoted_identity"},
}


def validate_lineage(records: list, artifact_paths: set, phase: str) -> list:
    lineage = [record for record in records if record["record"] == "lineage"]
    expected = LINEAGE_PHASES[phase]
    if len(lineage) != len(expected) or {case["case"] for case in lineage} != expected:
        raise ValueError(f"Incomplete manifest-lineage phase: {phase}")
    for case in lineage:
        rows = case["spark_rows"]
        if phase == "historical-check":
            new = rows[-1]
            if not isinstance(new[-2], int) or new[-2] < 2:
                raise ValueError(f"{case['case']}: missing distinct new row identity")
            rows = rows[:-1] + [new[:-2] + [None, new[-1]]]
        if row_bag(rows) != row_bag(case["independent_expected_rows"]):
            raise ValueError(f"{case['case']}: independent lineage row-bag mismatch")
        snapshots = case["snapshots"]
        if len(snapshots) != (2 if phase == "historical-check" else 1):
            raise ValueError(f"{case['case']}: missing expected snapshot observation")
        required_paths = {case["metadata"]}
        manifest_paths = set()
        for snapshot in snapshots:
            required_paths.add(snapshot["manifest_list"])
            for manifest in snapshot["raw_manifests"]:
                manifest_paths.add(manifest["path"])
                for entry in manifest["entries"]:
                    required_paths.add(entry["data_file"]["file_path"])
        if (required_paths | manifest_paths) - artifact_paths:
            raise ValueError(f"{case['case']}: incomplete lineage artifact export")
        if phase == "mixed":
            if case["mixed_manifest"] not in manifest_paths:
                raise ValueError("Missing mixed manifest from the snapshot list")
        elif not set(case["source_manifests"]) <= manifest_paths:
            raise ValueError(f"{case['case']}: missing original manifests")
    return lineage


def check_lineage_seed(receipt: dict, seed_path: pathlib.Path) -> None:
    seed_bytes = seed_path.read_bytes()
    seed = json.loads(seed_bytes)
    if seed["mode"] != "lineage" or seed["lineage_phase"] != "historical":
        raise ValueError("Expected a historical lineage seed receipt")
    for key in ("iceberg", "requested_warehouse", "namespace", "prefix"):
        if receipt["runtime"][key] != seed["runtime"][key]:
            raise ValueError(f"Lineage verification changed the seed {key}")
    by_case = {case["case"]: case for case in seed["lineage"]}
    for case in receipt["lineage"]:
        before = by_case[case["case"]]
        if case["table_uuid"] != before["table_uuid"] or case["snapshots"][0] != before["snapshots"][0]:
            raise ValueError(f"{case['case']}: observed a different seed table or snapshot")
    digests = {artifact["path"]: artifact["sha256"] for artifact in receipt["artifacts"]}
    for artifact in seed["artifacts"]:
        if artifact["kind"] != "metadata" and digests.get(artifact["path"]) != artifact["sha256"]:
            raise ValueError(f"Append changed a historical object: {artifact['path']}")
    receipt["lineage_seed_receipt"] = {
        "path": str(seed_path.resolve()), "sha256": hashlib.sha256(seed_bytes).hexdigest(),
    }


def delete_key(entry: dict) -> tuple:
    return tuple(entry.get(key) for key in
                 ("path", "spec_id", "referenced_data_file", "content_offset", "content_size"))


def delete_entry_for_comparison(entry: dict) -> dict:
    # Java can report an absent metrics map as null. Rewriting a manifest
    # through the Rust SDK serializes its empty map with no column statistics.
    optional_metrics = {"value_counts", "null_value_counts", "nan_value_counts",
                        "lower_bounds_base64", "upper_bounds_base64"}
    return {field: {} if field in optional_metrics and value is None else value
            for field, value in entry.items()}


def check_mutation_seed(receipt: dict, seed_path: pathlib.Path) -> None:
    seed_bytes = seed_path.read_bytes()
    seed = json.loads(seed_bytes)
    if seed["mode"] != "mutation-seed" or len(seed["cases"]) != 1:
        raise ValueError("Expected the one original materialization seed receipt")
    for key in ("iceberg", "iceberg_class_source", "requested_warehouse", "namespace", "prefix"):
        if receipt["runtime"][key] != seed["runtime"][key]:
            raise ValueError(f"Materialization verification changed the seed {key}")
    before, after = seed["cases"][0], receipt["cases"][0]
    lower, upper = before["generation"], after["generation"]
    if (before["table"] != after["table"] or lower["table_uuid"] != upper["table_uuid"]
            or upper["parent_snapshot"] != before["snapshot"]
            or upper["snapshot_sequence"] != lower["snapshot_sequence"] + 1):
        raise ValueError("DELETE must publish one child of the exact Java seed")
    if lower["format_version"] != 3 or upper["format_version"] != 3:
        raise ValueError("Materialization requires the upgraded v3 table")
    if lower["current_spec"] != upper["current_spec"]:
        raise ValueError("The mutation changed the historical partition setup")
    def by_data_path(entries):
        return {entry["file"]["path"]: entry for entry in entries}

    data = by_data_path(lower["live_data"])
    if (len(data) != 3 or len(lower["live_data"]) != 3 or len(upper["live_data"]) != 3
            or data != by_data_path(upper["live_data"])):
        raise ValueError("Materialization changed data entries, sequence or row lineage")
    if any(entry["file"]["spec_id"] == lower["current_spec"] for entry in data.values()):
        raise ValueError("All targets in this fixture must have a historical spec")

    before_deletes = {delete_key(entry): entry for entry in lower["live_deletes"]}
    after_deletes = {delete_key(entry): entry for entry in upper["live_deletes"]}
    if (len(before_deletes) != len(lower["live_deletes"])
            or len(after_deletes) != len(upper["live_deletes"])):
        raise ValueError("Delete receipt repeated a physical logical entry")
    old_dvs = {entry["referenced_data_file"]: entry for entry in lower["old_dvs"]}
    b, c = lower["target_b"], lower["untouched_c"]
    if old_dvs[b]["path"] != old_dvs[c]["path"] or delete_key(old_dvs[b]) == delete_key(old_dvs[c]):
        raise ValueError("Expected distinct target blobs in the original shared Puffin")
    # The old vectors already include the applicable position rows. Verify Java
    # actually suppresses the corresponding Parquet sources when a DV applies.
    tasks = {task["data"]["path"]: task for task in before["java_planFiles"]["tasks"]}
    for target in (b, c):
        position_inputs = [delete_key(entry) for entry in tasks[target]["deletes"]
                           if entry["content"] == "POSITION_DELETES"]
        if position_inputs != [delete_key(old_dvs[target])]:
            raise ValueError(f"Java seed did not observe the planned DV priority for {target}")

    removed = {delete_key(lower["exclusive"]), delete_key(old_dvs[b])}
    if before_deletes.keys() - after_deletes.keys() != removed:
        raise ValueError("Expected only the exclusive Parquet and B's old logical blob to be removed")
    preserved = set(before_deletes) - removed
    if preserved != {delete_key(lower["shared"]), delete_key(lower["shadowed"]),
                     delete_key(lower["equality"]), delete_key(old_dvs[c])}:
        raise ValueError("Seed delete inventory did not contain the intended immutable peers")
    if any(delete_entry_for_comparison(after_deletes[key]) != delete_entry_for_comparison(before_deletes[key])
           for key in preserved):
        raise ValueError("DELETE changed a shared, suppressed, equality, or untouched entry")

    created = [after_deletes[key] for key in after_deletes.keys() - before_deletes.keys()]
    expected_counts = {lower["target_a"]: 2, b: 3}
    if len(created) != 2 or {entry["referenced_data_file"]: entry["record_count"]
                              for entry in created} != expected_counts:
        raise ValueError("New DVs did not preserve deduplicated old plus selected positions")
    for entry in created:
        target = data[entry["referenced_data_file"]]["file"]
        if (entry["format"] != "PUFFIN" or entry["spec_id"] != target["spec_id"]
                or entry["partition"] != target["partition"]
                or entry["file_sequence"] != upper["snapshot_sequence"]
                or entry["data_sequence"] < target["data_sequence"]
                or entry["content_offset"] is None or not entry["content_size"]):
            raise ValueError("New DV has the wrong format, historical partition or sequence")

    digests = {artifact["path"]: artifact["sha256"] for artifact in receipt["artifacts"]}
    for artifact in seed["artifacts"]:
        if artifact["kind"] != "metadata" and digests.get(artifact["path"]) != artifact["sha256"]:
            raise ValueError(f"DELETE modified a historical object: {artifact['path']}")
    if any(entry["path"] not in digests for entry in created):
        raise ValueError("New Puffin artifacts were not retained")
    receipt["mutation_seed_receipt"] = {
        "path": str(seed_path.resolve()), "sha256": hashlib.sha256(seed_bytes).hexdigest(),
    }


LARGE_READ_GROUPS = {
    "large-default": {"static", "single", "pressure"},
    "large-expanded": {"static"},
    "large-replay": {"replay"},
}


def validate_large_reads(records: list, mode: str, artifacts: list) -> dict:
    entries = [item for item in records if item["record"] == "large-read"]
    cases = {item["case"]: item for item in entries}
    if len(entries) != len(cases) or set(cases) != LARGE_READ_GROUPS[mode]:
        raise ValueError("Incomplete large read fixture")
    by_path = {item["path"]: item for item in artifacts}
    for name, case in cases.items():
        metadata = by_path[case["metadata_location"]]
        if metadata["kind"] != "metadata" or case["format_version"] != 2:
            raise ValueError("Large read requires a frozen format v2 table")
        read = case["java_row_read"]
        if read["status"] != "success" or row_bag(read["rows"]) != row_bag(case["independent_expected_rows"]):
            raise ValueError(f"{name}: independent Java read mismatch")
        fields = json.loads(case["schema_json"])["fields"]
        if name == "static":
            if ([(f["id"], f["name"], f["type"], f["required"]) for f in fields]
                    != [(1, "v0", "long", True), (2, "v1", "long", True)]
                    or json.loads(case["spec_json"])["fields"]
                    or row_bag(read["rows"]) != row_bag([[17, 29], [31, 41]])
                    or case["data_size"] != by_path[case["data_path"]]["size"]
                    or case["record_count"] != 2 or case["data_sequence_number"] < 1):
                raise ValueError("Static Iceberg read contract differs from the required input")
            continue
        data_count, count = {"single": (1, 127), "pressure": (12, 1025), "replay": (9, 63)}[name]
        tasks = case["java_tasks"]
        deletes = case["deletes"]
        if (len(tasks) != data_count or len({t["path"] for t in tasks}) != data_count
                or len({d["path"] for d in deletes}) != count
                or [d["key"] for d in deletes] != [*range(1, count), 0]
                or case["equality_id"] != 2 or fields[1]["id"] != 2
                or any(by_path[d["path"]]["kind"] != "equality-delete" for d in deletes)):
            raise ValueError(f"{name}: missing distinct data or equality files")
        for task in tasks:
            if (by_path[task["path"]]["kind"] != "data" or task["record_count"] != 3
                    or sorted(task["delete_ordinals"]) != list(range(count))):
                raise ValueError(f"{name}: Java planned a different delete closure")
        if row_bag(read["rows"]) != row_bag([[i * 10 + j, 10000, 7] for i in range(data_count) for j in (1, 2)]):
            raise ValueError(f"{name}: last-file delete or duplicate-value evidence missing")
    return cases


def validate_orc_deletes(records: list, artifacts: list, *, pruning: bool = False) -> dict:
    position = {f"v{v}_{layout}" for v in (2, 3) for layout in ("full", "partial", "absent")}
    position.add("v3_stored")
    same = {"same_position", "same_equality"}
    timestamp = {"bounded", "unbounded"}
    binary = {"key_b": (2, "binary"), "key_f": (3, "fixed[16]"), "key_u": (4, "uuid")}
    labels = position | same | timestamp | binary.keys() | {"composite", "bad_key"}
    if pruning:
        labels = {"v2_partial", "v2_absent", "v3_absent", "v3_stored", "bounded"}
    phases = {label: (["original", "position_only", "final"] if label in position else
                      ["final"] if label in same else ["original", "final"]) for label in labels}
    rows = [r for r in records if r["record"] == "orc-deletes"]
    observed = {(r["case"], r["phase"]): r for r in rows}
    if len(rows) != len(observed) or observed.keys() != {(k, p) for k in labels for p in phases[k]}:
        raise ValueError("Incomplete ORC delete snapshot matrix")
    sources = {a["path"]: a for a in artifacts}
    # These hashes bind the physical stripe directories, not the manifest hints.
    orders = "d7a8b46e2cade2024c9cb9cd6ce19f07874f01fe96f711f9f17322805b6247c0"
    stored = "1c2dc35bbaad8921762417ad6798fc0c04c04560bf5c0a10fe5e02f4955cf651"
    day = "118d2ca48cc123bc42b3a2a366066a171aedad56f12e7dae44d73ea45a0a87b1"
    keys = "ebcb733d0ddcb5ded1283ec4c69a577adcc415e053b3345b60f4c3987656466f"
    result = {}
    for label in sorted(labels):
        result[label] = {}
        previous = None
        for phase in phases[label]:
            entry = observed[label, phase]
            result[label][phase] = entry
            context = f"{label}/{phase}"
            if (not entry["snapshot"] or entry["manifest_list"] not in sources
                    or entry["metadata"] not in sources):
                raise ValueError(f"{context}: missing exported snapshot")
            data, pos, eq = [], [], []
            for row in entry["files"]:
                f = row["file"]
                if (row["manifest"] not in sources or sources[f["path"]]["size"] != f["file_size"]
                        or not 0 < f["data_sequence"] <= entry["sequence"]):
                    raise ValueError(f"{context}: invalid live file")
                {"DATA": data, "POSITION_DELETES": pos, "EQUALITY_DELETES": eq}[f["content"]].append(row)
            if previous:
                old = {r["file"]["path"] for r in previous["files"]}
                if entry["parent"] != previous["snapshot"] or not old <= {r["file"]["path"] for r in entry["files"]}:
                    raise ValueError(f"{context}: the previous snapshot's files must still be live")
            previous = entry
            want_pos = label in position and phase != "original" or label == "same_position"
            want_eq = phase == "final" and label != "same_position"
            count = 3 if label in same else 2 if label in position or label == "composite" else 1
            if (len(data), len(pos), len(eq)) != (count, int(want_pos), int(want_eq)):
                raise ValueError(f"{context}: wrong data/position/equality file counts")
            orc, = (r for r in data if r["file"]["format"] == "ORC")
            o = orc["file"]
            digest = (stored if label == "v3_stored" else day if label in timestamp else
                      keys if label in binary else orders)
            if (sources[o["path"]]["sha256"] != digest or o["record_count"] != (1 if digest == day else 4)
                    or any(r["file"]["format"] != "PARQUET" or r["file"]["record_count"] != 1
                           for r in data if r != orc)):
                raise ValueError(f"{context}: unexpected physical inputs")
            inputs = entry["inputs"]
            if digest in (orders, stored):
                directory = [(3, 2), (513 if digest == stored else 411, 2)]
                entry["physical_stripes"] = directory
                offsets = [offset for offset, _ in directory]
                expected = [] if label.endswith("_absent") else offsets[1:] if label.endswith("_partial") else offsets
                if pruning:
                    if inputs["split_target"] <= o["file_size"]:
                        raise ValueError(f"{context}: byte split separates stripes")
                    if digest == stored:
                        expected = []
                    # Both SHA-pinned directories have these signed LONG extrema.
                    entry["order_id_bounds"] = [[11, 12], [13, 14]]
                    if not expected:
                        entry["byte_ranges"] = [[0, o["file_size"]]]
                if (orc["offsets"] or []) != expected:
                    raise ValueError(f"{context}: incorrect split hints")
            if label in same:
                if (sorted(r["p"] for r in data if r != orc) != [1, 2]
                        or any(r["file"]["data_sequence"] != 1 for r in data if r != orc)
                        or o["data_sequence"] != 2):
                    raise ValueError(f"{context}: missing old rows in both partitions")
            if label in position:
                v3 = label.startswith("v3")
                if o["data_sequence"] != (2 if v3 else 1) or orc["p"] != 1 or inputs["target"] != o["path"]:
                    raise ValueError(f"{context}: wrong target")
                if v3 and (orc["first_row_id"] != 1000 or orc["manifest_first_row_id"] != 1000):
                    raise ValueError(f"{context}: missing original row identity")
                visible = {"original": [0, 1, 2, 3], "position_only": [0, 1, 3], "final": [0, 3]}[phase]
                entry["expected_orc_rows"] = [
                    {"order_id": i + 11, "pos": i,
                     "row_id": (900 if digest == stored and i == 3 else 1000 + i) if v3 else None,
                     "updated": (1 if digest == stored and i == 3 else 2) if v3 else None}
                    for i in visible]
            if pos:
                d = pos[0]["file"]
                if (d["partition"] != o["partition"] or d["record_count"] != 1
                        or d["data_sequence"] != (2 if label in same else 4 if label.startswith("v3") else 3)
                        or inputs["target"] != o["path"] or inputs["position"] != 2):
                    raise ValueError(f"{context}: wrong position scope")
                if label.startswith("v3"):
                    if (d["format"] != "PUFFIN" or d["referenced_data_file"] != o["path"]
                            or d["content_offset"] < 4 or d["content_size"] <= 0
                            or d["content_offset"] + d["content_size"] > d["file_size"]
                            or pos[0]["dv_positions"] != [2]):
                        raise ValueError(f"{context}: wrong deletion vector")
                else:
                    for bound in ("lower_bounds_base64", "upper_bounds_base64"):
                        if (d["format"] != "PARQUET" or base64.b64decode(d[bound]["2147483546"]).decode() != o["path"]
                                or base64.b64decode(d[bound]["2147483545"]) != (2).to_bytes(8, "little")):
                            raise ValueError(f"{context}: wrong Parquet path or position")
            if not eq:
                continue
            d = eq[0]["file"]
            expected = {3: "int"}
            if label in timestamp:
                expected = {2: "timestamp"}
                if inputs != {"seconds_from_2015": -1420070400, "nanos": 1000, "key_us": 1}:
                    raise ValueError(f"{context}: wrong physical timestamp")
                for file, micros in ((o, -999999 if label == "bounded" else None), (d, 1)):
                    if file["null_value_counts"]["2"] != 0:
                        raise ValueError(f"{context}: missing zero-null proof")
                    for bound in ("lower_bounds_base64", "upper_bounds_base64"):
                        raw = (file[bound] or {}).get("2")
                        if ((raw is None) != (micros is None)
                                or raw is not None and base64.b64decode(raw) != micros.to_bytes(8, "little", signed=True)):
                            raise ValueError(f"{context}: wrong timestamp bound")
            elif label in binary:
                field_id, key_type = binary[label]
                expected = {field_id: key_type}
                if (inputs["encoding"] != "DIRECT" or inputs["hits"] != [11, 13, 14]
                        or base64.b64decode(inputs["bytes"]) != bytes(range(128, 144))):
                    raise ValueError(f"{context}: wrong binary input")
            elif label == "composite":
                expected = {3: "int", 17: "long"}
                rows_in = inputs["rows"]
                if (entry["spec"]["fields"] or len(inputs["keys"]) != 4
                        or any(([c, a] in inputs["keys"]) != hit for _, _, c, a, hit in rows_in)
                        or [a for _, region, _, a, hit in rows_in if not hit and region == "CN"] != [1300, 1400]):
                    raise ValueError("Invalid global composite key witnesses")
            elif label == "bad_key":
                expected = {4: "double"}
            else:
                for bound in ("lower_bounds_base64", "upper_bounds_base64"):
                    key = 101 if label == "same_equality" else 102
                    if base64.b64decode(d[bound]["3"]) != key.to_bytes(4, "little"):
                        raise ValueError(f"{context}: wrong customer key")
            types = {f["id"]: f["type"] for f in entry["schema"]["fields"]}
            if (d["format"] != "PARQUET" or d["record_count"] != (4 if label == "composite" else 1)
                    or d["equality_ids"] != list(expected) or any(types[k] != v for k, v in expected.items())
                    or d["data_sequence"] != entry["sequence"] or d["partition"] != o["partition"]
                    or (d["data_sequence"] == o["data_sequence"]) != (label == "same_equality")):
                raise ValueError(f"{context}: wrong key, sequence or partition")
    return result


def validate_orc_nested(records: list, artifacts: list) -> dict:
    rows = [r for r in records if r["record"] == "orc-nested"]
    cases = {r["case"]: r for r in rows}
    sources = {item["path"]: item for item in artifacts}
    if len(rows) != 3 or len({r["snapshot"] for r in rows}) != 3:
        raise ValueError("Expected three distinct nested snapshots")

    def fields(schema):
        buyer = next(f for f in schema["fields"] if f["name"] == "buyer")
        return {f["name"]: f for f in buyer["type"]["fields"]}

    old = fields(cases["original"]["schema"])
    for label, fmt, valid, identity in [
        ("original", "ORC", [True, False], None),
        ("evolved", "ORC", [True], "CN"),
        ("mixed", "PARQUET", [True], "US"),
    ]:
        row = cases[label]
        file = row["file"]
        if (row["parent_valid"] != valid or row["identity"] != identity or file["format"] != fmt
                or file["record_count"] != len(valid) or file["file_size"] != sources[file["path"]]["size"]):
            raise ValueError(f"{label}: unexpected nested writer input")
        physical = fields(row["physical"])
        if label == "original":
            if physical != old or "tier" in old or row["spec"]["fields"]:
                raise ValueError("Unexpected historical schema or partition")
            continue
        spec, = row["spec"]["fields"]
        if (spec["source-id"] != old["city"]["id"] or spec["transform"] != "identity"
                or ("city" in physical) != (label == "mixed")
                or physical["display_name"]["id"] != old["name"]["id"]
                or physical["code"]["id"] != old["code"]["id"]
                or physical["code"]["type"] != "long" or "tier" not in physical):
            raise ValueError(f"{label}: unexpected nested evolution")
    return cases


def validate_orc_scalars(records: list, artifacts: list) -> dict:
    rows = [r for r in records if r["record"] == "orc-scalars"]
    cases = {r["case"]: r for r in rows}
    expected = {"events": ["ORC"], "nano": ["ORC"], "buckets": ["ORC", "ORC"],
                "mixed": ["ORC", "PARQUET"]}
    if len(rows) != len(expected) or cases.keys() != expected.keys():
        raise ValueError("Incomplete ORC scalar matrix")
    sources = {item["path"]: item for item in artifacts}
    digests = {
        "events": "e551572c7cb8e22335ab97f0e468546e740bb12aca51a5dbeaa60aae9325d599",
        "nano": "c1257654c9540ab55f0c001d84ac57035070ebcc07a1a07cff753955f9346961",
        "bucket4": "cdafdbd4bf6500b850c33646aa95eeebbfa372aa7818f784753d63a3095c9c4b",
        "bucket14": "624153bee55397cabc444bf0dd8cfd23318199f6f334c3426047f5a49659dd4e",
    }
    for label, case in cases.items():
        files = case["files"]
        if not case["snapshot"] or sorted(r["file"]["format"] for r in files) != expected[label]:
            raise ValueError(f"{label}: missing snapshot or unexpected formats")
        if label == "buckets" and ({r["bucket"] for r in files} != {4, 14}
                                   or len({r["manifest"] for r in files}) != 2):
            raise ValueError("Expected separate manifests for the two writer buckets")
        for row in files:
            file = row["file"]
            source = sources[file["path"]]
            count = 4 if label in ("events", "nano") else 1
            if (row["manifest"] not in sources or file["record_count"] != count
                    or source["size"] != file["file_size"]):
                raise ValueError(f"{label}: invalid scalar input")
            key = label
            if label == "buckets":
                key = f'bucket{row["bucket"]}'
                micros = -999999 if row["bucket"] == 14 else 1
                for name in ("lower_bounds_base64", "upper_bounds_base64"):
                    raw = base64.b64decode(file[name]["2"], validate=True)
                    if raw != micros.to_bytes(8, "little", signed=True):
                        raise ValueError(f"{key}: unexpected writer bound")
            if label != "mixed" and source["sha256"] != digests[key]:
                raise ValueError(f"{key}: distinct from Trino 484 writer output")
    return cases


def validate_orc(records: list, artifacts: list) -> dict:
    scans = [r for r in records if r["record"] == "orc-scan"]
    cases = {r["case"]: r for r in scans}
    names = {"full", "partial", "absent", "mixed", "twice", "p_delete", "empty", "days"}
    if len(scans) != len(names) or set(cases) != names:
        raise ValueError("Incomplete ORC scan matrix")
    # The independent writer's directory (offset, rows) is (3, 2), (189, 2).
    # Check the exact bytes retrieved from storage, not the split hints.
    sources = {item["path"]: item for item in artifacts}
    for label, entry in cases.items():
        files = entry["files"]
        formats = sorted(row["file"]["format"] for row in files)
        expected = ["ORC"]
        if label in {"mixed", "days", "p_delete"}:
            expected.append("PARQUET")
        if label == "twice":
            expected.append("ORC")
        if not entry["snapshot"] or formats != expected:
            raise ValueError(f"{label}: missing snapshot or unexpected formats {formats}")
        if label != "days" and not any(f["name"] == "amount" and f["id"] == 17
                                       for f in entry["schema"]["fields"]):
            raise ValueError(f"{label}: expected amount with ID 17")
        for row in files:
            file = row["file"]
            if row["manifest"] not in sources:
                raise ValueError(f"{label}: missing manifest bytes")
            if file["format"] != "ORC":
                if file["record_count"] != 1:
                    raise ValueError(f"{label}: unexpected Parquet count")
                continue
            digest = "61b5e2bd3aeaef61323545d90020b2bcdb2256a10c71cc885a866e21c98863b9"
            offsets, count = [3, 189], 4
            if label == "empty":
                digest = "d5048d62c738443c0dc75691ab36b472a8ab35606689fab0f6c6d945e288d7a8"
                offsets, count = [], 0
            if label == "days":
                digest = "118d2ca48cc123bc42b3a2a366066a171aedad56f12e7dae44d73ea45a0a87b1"
                offsets, count = [], 1
                if row["partition_day"] != -1 or len({r["manifest"] for r in files}) != 2:
                    raise ValueError("Expected a dedicated pre-epoch ORC manifest")
                for key in ("lower_bounds_base64", "upper_bounds_base64"):
                    bound = base64.b64decode(file[key]["2"], validate=True)
                    if int.from_bytes(bound, "little", signed=True) != -999999:
                        raise ValueError("Unexpected writer timestamp bound")
            if label == "absent":
                offsets = []
            if label == "partial":
                offsets = [189]
            source = sources[file["path"]]
            if (source["sha256"] != digest or source["size"] != file["file_size"]
                    or (row["offsets"] or []) != offsets or file["record_count"] != count):
                raise ValueError(f"{label}: unexpected physical input or manifest hints")
    entries = [r for r in records if r["record"] == "orc-default"]
    defaults = {r["case"]: r["schema"]["fields"][1] for r in entries}
    if len(entries) != 6 or set(defaults) != {
            "us_initial", "us_write", "ns_initial", "ns_write", "us_whole", "us_positive"}:
        raise ValueError("Incomplete external defaults matrix")
    for label, field in defaults.items():
        unit, kind = label.split("_")
        key = "write-default" if kind == "write" else "initial-default"
        expected = "1969-12-31T23:59:59." + ("999999999" if unit == "ns" else "999999")
        if kind == "whole":
            expected = "1969-12-31T23:59:59"
        if kind == "positive":
            expected = "1970-01-01T00:00:00.000001"
        if (field["type"] != ("timestamptz_ns" if unit == "ns" else "timestamptz")
                or field[key] not in (expected + "Z", expected + "+00:00")):
            raise ValueError(f"{label}: unexpected external default {field}")
    return {"cases": cases, "defaults": defaults, "stripes": [[3, 2], [189, 2]]}


def validate(log: pathlib.Path, output: pathlib.Path, mode: str,
             lineage_phase: Optional[str] = None, lineage_seed: Optional[pathlib.Path] = None,
             mutation_seed: Optional[pathlib.Path] = None) -> dict:
    text = re.sub(r"\x1b\[[0-9;]*m", "", log.read_text())
    if "UEA4G_COMPLETE" not in text.splitlines():
        raise ValueError("Missing completion marker; Scala compilation or execution failed")
    records = [json.loads(line.removeprefix("UEA4G_RECEIPT "))
               for line in text.splitlines() if line.startswith("UEA4G_RECEIPT ")]
    runtime = [r for r in records if r["record"] == "runtime"]
    if len(runtime) != 1 or "1.11.0" not in runtime[0]["iceberg"]:
        raise ValueError("Expected exactly one Iceberg 1.11.0 runtime receipt")
    cases = [r for r in records if r["record"] == "case"]
    names = [r["case"] for r in cases]
    if len(names) != len(set(names)):
        raise ValueError("Duplicate case names")
    expected = {f"same_commit_{kind}" for kind in ("position", "equality", "dv")}
    if mode in LARGE_READ_GROUPS or mode in ("lineage", "manifest-pruning", "orc-scan", "orc-deletes", "orc-pruning", "orc-nested", "orc-scalars"):
        expected = set()
    elif mode == "mutation-seed":
        expected = {"materialization_seed"}
    elif mode == "mutation-check":
        expected = {"materialization_after"}
    elif mode == "promotion":
        expected = {f"promotion_{partition}_{scan}" for partition in ("partitioned", "unpartitioned")
                    for scan in ("before", "snapshot", "current_projection")}
    elif mode == "projection":
        expected = {"equality_promoted_type_fields_current_projection"}
    elif mode == "corpus":
        expected = {"same_commit_dv_equality", "same_commit_position_equality", "multi_target_position", "multi_blob_dv",
                    "legacy_position_before_upgrade", "legacy_position_dv_equality",
                    "cumulative_dv_from", "cumulative_dv_to", "data_sequence_rewrite",
                    "global_partition_field_groups", "same_puffin_endpoint_from", "same_puffin_endpoint_to",
                    "equivalent_position_from", "equivalent_dv_to",
                    "position_ranges_full", "position_ranges_missing_stats", "position_ranges_long_prefix",
                    "equality_null", "equality_nan_signed_zero", "equality_promoted_int",
                    "equality_promoted_float", "equality_disjoint_bounds", "equality_missing_bounds"}
    if mode == "anomalies":
        expected |= {f"{kind}_{variant}" for kind in ("position", "equality", "dv")
                     for variant in ("duplicate_same_manifest", "duplicate_cross_manifest",
                                     "duplicate_manifest_reference", "same_address_sequence",
                                     "same_address_record_count", "same_address_scope",
                                     "added_null_sequence", "existing_null_sequence", "deleted_null_sequence")}
        expected |= {f"{kind}_{variant}" for kind in ("position", "dv")
                     for variant in ("cross_partition", "cross_spec")}
        expected |= {"dv_older_than_exact_target", "dv_distinct_same_target",
                     "dv_same_address_reference", "dv_unmatched_target_control",
                     "position_explicit_reference_control", "position_explicit_cross_partition",
                     "position_explicit_cross_spec"}
        expected |= {"data_existing_null_sequence", "v1_sequence_zero", "same_commit_equality_wide",
                     "equality_same_address_fields", "equality_promoted_type_fields"}
    if set(names) != expected:
        raise ValueError(f"Incomplete matrix: missing={expected-set(names)}, extra={set(names)-expected}")
    for case in cases:
        for phase in ("java_planFiles", "java_row_read"):
            if case[phase]["status"] not in ("success", "error"):
                raise ValueError(f"{case['case']}: missing actual {phase} outcome")
            if case[phase]["status"] == "error" and not case[phase].get("error", {}).get("class"):
                raise ValueError(f"{case['case']}: missing exception identity")
        independent = case["independent_expected_rows"]
        if mode == "corpus" and independent is None:
            raise ValueError(f"{case['case']}: missing independent Java row proof")
        if independent is not None:
            if case["java_planFiles"]["status"] != "success" or case["java_row_read"]["status"] != "success":
                raise ValueError(f"{case['case']}: compliant control failed")
            matches = row_bag(independent) == row_bag(case["java_row_read"]["rows"])
            case["independent_oracle_matched"] = matches
            if mode != "promotion" and not matches:
                raise ValueError(f"{case['case']}: independent row-bag mismatch")
            # A positive fixture must prove same-commit sequence semantics from
            # actual planned file facts, not merely use addRows/addDeletes calls.
            tasks = case["java_planFiles"]["tasks"]
            if case["case"] in {"equality_nan_signed_zero", "equality_promoted_float", "equality_promoted_int"}:
                key_type = "long" if case["case"] == "equality_promoted_int" else "double"
                schema = {f["id"]: f["type"] for f in case["scan"]["scan_schema"]["fields"]}
                keys = [d for task in tasks for d in task["deletes"]]
                if (schema.get(4) != key_type or not keys
                        or any(d["content"] != "EQUALITY_DELETES" or d["format"] != "PARQUET"
                               or d["equality_ids"] != [4] for d in keys)):
                    raise ValueError(f"{case['case']}: missing planned equality field 4 of type {key_type}")
            if case["case"] == "v1_sequence_zero":
                if any(t["data"]["data_sequence"] != 0 or t["data"]["file_sequence"] != 0 for t in tasks):
                    raise ValueError("v1 files must inherit sequence zero")
                continue
            if case["case"] not in {"same_commit_position", "same_commit_equality", "same_commit_dv",
                                    "same_commit_equality_wide"}:
                continue
            new_tasks = [t for t in tasks if t["data"]["data_sequence"] == 2]
            old_tasks = [t for t in tasks if t["data"]["data_sequence"] == 1]
            if len(new_tasks) != 1 or len(old_tasks) != 1:
                raise ValueError(f"{case['case']}: missing actual sequence 1/2 files")
            if case["case"].startswith("same_commit_equality"):
                if new_tasks[0]["deletes"] or not old_tasks[0]["deletes"]:
                    raise ValueError("Equality must apply to the old file only")
            elif len(new_tasks[0]["deletes"]) != 1 or new_tasks[0]["deletes"][0]["data_sequence"] != 2:
                raise ValueError("Position/DV must apply at equal data sequence")
    artifacts = []
    artifact_dir = output / "artifacts"
    artifact_dir.mkdir(exist_ok=True)
    for source in (r for r in records if r["record"] == "artifact"):
        item = source.copy()
        content = base64.b64decode(item.pop("base64"), validate=True)
        if len(content) != item["size"] or hashlib.sha256(content).hexdigest() != item["sha256"]:
            raise ValueError(f"Artifact digest mismatch: {item['path']}")
        suffix = ".metadata.json" if item["kind"] == "metadata" else pathlib.PurePosixPath(item["path"]).suffix
        relative = pathlib.Path("artifacts") / (item["sha256"] + suffix)
        (output / relative).write_bytes(content)
        item["local_path"] = str(relative)
        artifacts.append(item)
    registrations = [r["result"] for r in records if r["record"] == "registration"]
    artifact_paths = {artifact["path"] for artifact in artifacts}
    for case in cases:
        required_paths = {case["metadata"]}
        for task in case["java_planFiles"].get("tasks", case["java_planFiles"].get("partial_tasks", [])):
            required_paths.add(task["data"]["path"])
            required_paths.update(member["path"] for member in task["deletes"])
        if required_paths - artifact_paths:
            raise ValueError(f"{case['case']}: missing exported metadata/content artifacts")
    if mode == "anomalies" and len(registrations) != 1:
        raise ValueError("Missing REST registration capability observation")
    endpoints = [r for r in records if r["record"] == "endpoint-oracle"]
    if mode == "corpus" and {r["case"] for r in endpoints} != {
            "cumulative_dv", "same_puffin_endpoint_blobs", "equivalent_position_to_dv"}:
        raise ValueError("Incomplete endpoint oracle matrix")
    by_snapshot = {(case["table"], case["snapshot"]): case for case in cases}
    for endpoint in endpoints:
        lower = by_snapshot[(endpoint["table"], endpoint["from_snapshot"])]
        upper = by_snapshot[(endpoint["table"], endpoint["to_snapshot"])]
        old_rows, new_rows = (row_bag(case["java_row_read"]["rows"]) for case in (lower, upper))
        if old_rows - new_rows != row_bag(endpoint["independent_removed_rows"]):
            raise ValueError(f"{endpoint['case']}: endpoint removed row-bag mismatch")
        if new_rows - old_rows != row_bag(endpoint["independent_added_rows"]):
            raise ValueError(f"{endpoint['case']}: endpoint added row-bag mismatch")
    receipt = {"runtime": runtime[0], "mode": mode, "cases": cases,
               "artifacts": artifacts, "registrations": registrations, "endpoint_oracles": endpoints}
    if mode in LARGE_READ_GROUPS:
        receipt["large_reads"] = validate_large_reads(records, mode, artifacts)
    if mode == "orc-pruning":
        receipt["orc_pruning"] = validate_orc_deletes(records, artifacts, pruning=True)
    if mode == "orc-deletes":
        receipt["orc_deletes"] = validate_orc_deletes(records, artifacts)
    if mode == "orc-nested":
        receipt["orc_nested"] = validate_orc_nested(records, artifacts)
    if mode == "orc-scalars":
        receipt["orc_scalars"] = validate_orc_scalars(records, artifacts)
    if mode == "orc-scan":
        receipt["orc"] = validate_orc(records, artifacts)
    if mode == "manifest-pruning":
        visits = [r for r in records if r["record"] == "manifest-pruning"]
        if {case["case"] for case in visits} != {"historical", "current", "missing-summary"} or len(visits) != 3:
            raise ValueError("Expected distinct historical, current and missing-summary phase controls")
        cases_by_name = {case["case"]: case for case in visits}
        old, current, absent = (cases_by_name[name] for name in ("historical", "current", "missing-summary"))
        if old["snapshot"] == current["snapshot"] or absent["snapshot"] != current["snapshot"]:
            raise ValueError("Phase inputs must cover a real historical endpoint and the same current snapshot without one summary")
        if absent["manifest_list"] == current["manifest_list"] or len({old["table"], current["table"], absent["table"]}) != 2:
            raise ValueError("Missing-summary control must have its own list and table registration")
        def by_path(case):
            return {m["path"]: m for m in case["manifests"]}
        with_summary, without_summary = by_path(current), by_path(absent)
        if set(with_summary) != set(without_summary):
            raise ValueError("Summary control changed physical manifests")
        changed = [path for path in with_summary if with_summary[path] != without_summary[path]]
        if len(changed) != 1 or with_summary[changed[0]]["kind"] != "prunable" or without_summary[changed[0]]["kind"] != "missing":
            raise ValueError("Summary control must remove only the prunable descriptor summary")
        changed_path = changed[0]
        allowed = {"kind": "missing", "lower": None, "upper": None}
        if (with_summary[changed_path] | allowed) != without_summary[changed_path]:
            raise ValueError("Removing the summary changed other descriptor facts")
        for case in visits:
            kinds = {m["kind"] for m in case["manifests"]}
            if not {"kept", "delete"}.issubset(kinds):
                raise ValueError(f"{case['case']}: missing necessary data or delete control")
            if len(case["manifests"]) != len(by_path(case)):
                raise ValueError(f"{case['case']}: duplicate manifest paths")
            sources = {case["manifest_list"], *by_path(case)}
            if sources - artifact_paths:
                raise ValueError(f"{case['case']}: descriptor evidence is incomplete")

        # Freeze object labels from the writer's live entries, before any engine query.
        field_id = str(current["id_field_id"])

        def id_bound(bounds):
            raw = base64.b64decode(bounds[field_id], validate=True)
            if len(raw) != 8:
                raise ValueError("Expected an Iceberg Long bound for id")
            return int.from_bytes(raw, "little", signed=True)

        # The record counts include rows removed by the equality and position deletes.
        data = {
            (11, 12, 3): ("data-keep", "kept"),
            (13, 13, 1): ("data-later", "kept"),
            (21, 22, 2): ("data-other", "prunable"),
        }
        deletes = {"EQUALITY_DELETES": "equality-delete", "POSITION_DELETES": "position-delete"}
        paths = set()
        historical = by_path(old)
        for entry in current["files"]:
            path = entry["path"]
            if not path or path in paths or path in artifact_paths:
                raise ValueError(f"Missing or ambiguous content file path: {path}")
            paths.add(path)
            manifest = with_summary[entry["manifest_path"]]
            if entry["spec_id"] != manifest["spec_id"]:
                raise ValueError(f"File and manifest have different partition specs: {path}")
            count = entry["record_count"]
            if entry["content"] == "DATA":
                low = id_bound(entry["lower_bounds_base64"])
                high = id_bound(entry["upper_bounds_base64"])
                expected = data.pop((low, high, count), None)
                if (expected is None or entry["value_counts"][field_id] != count
                        or entry["null_value_counts"][field_id] != 0):
                    raise ValueError(f"Unexpected or repeated id metrics for {path}: {low}, {high}, {count}")
                role, kind = expected
                appended = manifest["path"] not in historical
                if manifest["kind"] != kind or appended != (role == "data-later"):
                    raise ValueError(f"Wrong data manifest for {role}: {path}")
                entry.update(id_lower=low, id_upper=high)
            else:
                role = deletes.pop(entry["content"], None)
                if role is None or count != 1 or manifest["kind"] != "delete":
                    raise ValueError(f"Unexpected or repeated delete file: {path}")
                if role == "equality-delete" and entry["equality_ids"] != [current["id_field_id"]]:
                    raise ValueError(f"Expected equality deletion on id: {path}")
            entry["role"] = role
        if data or deletes:
            raise ValueError(f"Missing live files in the current snapshot: {data}, {deletes}")
        receipt["phase_controls"] = visits
    if mode == "lineage":
        receipt["lineage_phase"] = lineage_phase
        receipt["lineage"] = validate_lineage(records, artifact_paths, lineage_phase)
        if lineage_seed is not None:
            check_lineage_seed(receipt, lineage_seed)
    if mode == "mutation-check":
        if mutation_seed is None:
            raise ValueError("Materialization check requires the original seed receipt")
        check_mutation_seed(receipt, mutation_seed)
    (output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    for case in cases:
        planned = case["java_planFiles"]
        rows = case["java_row_read"]
        print(f"{case['case']}: plan={planned['status']} rows={rows['status']} independent={case.get('independent_oracle_matched')}")
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=pathlib.Path)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--mode", choices=(*LARGE_READ_GROUPS, "orc-scan", "orc-deletes", "orc-pruning", "orc-nested", "orc-scalars", "positive", "anomalies", "corpus", "promotion", "projection", "manifest-pruning", "lineage",
                                           "mutation-seed", "mutation-check"), required=True)
    parser.add_argument("--lineage-phase", choices=LINEAGE_PHASES)
    parser.add_argument("--lineage-seed-receipt", type=pathlib.Path)
    parser.add_argument("--mutation-seed-receipt", type=pathlib.Path)
    args = parser.parse_args()
    if (args.mode == "lineage") != (args.lineage_phase is not None):
        parser.error("--lineage-phase is required with --mode lineage and unavailable otherwise")
    if (args.lineage_phase == "historical-check") != (args.lineage_seed_receipt is not None):
        parser.error("--lineage-seed-receipt is required with historical-check and unavailable otherwise")
    if (args.mode == "mutation-check") != (args.mutation_seed_receipt is not None):
        parser.error("--mutation-seed-receipt is required with mutation-check and unavailable otherwise")
    validate(args.log, args.output, args.mode, args.lineage_phase, args.lineage_seed_receipt,
             args.mutation_seed_receipt)
