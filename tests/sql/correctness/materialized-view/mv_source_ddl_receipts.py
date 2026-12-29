# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0.

"""Verify source DDL and the retained Iceberg MV publication through REST."""

import argparse
import base64
from io import BytesIO
import json
from pathlib import Path
import re
import sys
from urllib.error import HTTPError

sys.dont_write_bytecode = True
from mv_public_view_read_receipts import capture, member, read_json


VIEWS = {
    "missing": ("missing_inline", "missing_fail"),
    "rewrite": ("agg_mv",),
    "columns": ("columns_inline", "columns_fail"),
}


def source_table(uri, namespace, name):
    try:
        table = read_json(uri, "v1", "namespaces", namespace, "tables", name)["metadata"]
    except HTTPError as error:
        if error.code == 404:
            return None
        raise
    schema = member(table["schemas"], "schema-id", table["current-schema-id"])
    return {
        "uuid": table["table-uuid"],
        "schema_id": schema["schema-id"],
        "field_ids": {field["name"]: field["id"] for field in schema["fields"]},
        "snapshot": table["current-snapshot-id"],
    }


def varint(stream):
    value = 0
    for shift in range(0, 70, 7):
        [byte] = stream.read(1)
        value |= (byte & 127) << shift
        if byte < 128:
            return value
    raise ValueError("invalid varint in MV binding")


def protobuf_fields(raw):
    """Read field coordinates from the binding.proto scalars and byte strings."""
    fields = {}
    stream = BytesIO(raw)
    while stream.tell() < len(raw):
        field, wire = divmod(varint(stream), 8)
        if wire == 0:
            value = varint(stream)
        elif wire == 2:
            size = varint(stream)
            value = stream.read(size)
            assert len(value) == size
        else:
            raise ValueError(f"unexpected protobuf wire type {wire}")
        fields.setdefault(field, []).append(value)
    return fields


def bound_region(uri, namespace, publication):
    storage = publication["storage_pointer"]["name"]
    table = read_json(uri, "v1", "namespaces", namespace, "tables", storage)["metadata"]
    frame, revision, _ = publication["publication_record"].split(".")
    assert frame == "2", frame
    binding = json.loads(table["properties"]["novarocks.doc.v2.rev." + revision])
    assert binding["id"] == revision
    assert binding["format"] == {"owner": "novarocks.mv", "name": "binding", "version": 8}
    content = binding["content"]
    fields = protobuf_fields(base64.urlsafe_b64decode(content + "=" * (-len(content) % 4)))
    assert fields[1] == [8]
    [occurrence] = map(protobuf_fields, fields[3])
    assert occurrence[17] == [b"\x08\x01"]
    assert occurrence[3] == [namespace.encode()] and occurrence[4] == [b"orders"]
    nodes = [
        protobuf_fields(node)
        for raw in occurrence[13]
        for node in protobuf_fields(raw)[1]
    ]
    [region] = [node for node in nodes if node[4] == [b"region"]]
    [field_id] = region[1]
    assert len(field_id) == 4
    [output] = [
        candidate for candidate in map(protobuf_fields, fields[4]) if candidate[2] == [b"region"]
    ]
    [ordinal] = output[1]
    [occurrence_id] = occurrence[1]
    assert ordinal == 1 and publication["fields"][ordinal]["name"] == "region"
    return {
        "binding": binding,
        "occurrence": occurrence_id,
        "field_id": int.from_bytes(field_id, "big", signed=True),
        "output_ordinal": ordinal,
    }


def take_receipt(group, uri, namespace):
    views = {name: capture(uri, namespace, name) for name in VIEWS[group]}
    region = None
    if group == "columns":
        region = {name: bound_region(uri, namespace, publication) for name, publication in views.items()}
    return {
        "source": source_table(uri, namespace, "orders"),
        "control": source_table(uri, namespace, "orders_without_mv") if group != "rewrite" else None,
        "views": views,
        "bound_region": region,
    }


def verify_before(group, namespace, receipt):
    source = receipt["source"]
    assert source is not None and source["snapshot"] > 0
    if group != "rewrite":
        control = receipt["control"]
        assert control is not None and control["snapshot"] > 0
        assert control["uuid"] != source["uuid"] and control["field_ids"] == source["field_ids"]
    for name, publication in receipt["views"].items():
        [bound_source] = publication["refresh_state"]["source-states"]
        assert bound_source["type"] == "table" and bound_source["ref"] == "main"
        assert bound_source["namespace"] == [namespace] and bound_source["name"] == "orders"
        assert bound_source["uuid"] == source["uuid"]
        assert bound_source["snapshot-id"] == source["snapshot"]
        if group != "rewrite":
            assert publication["view_strategy"] == {
                "trino.materialized-view.grace-period": "PT0S",
                "trino.materialized-view.when-stale-behavior": name.rsplit("_", 1)[1].upper(),
            }
        if group == "columns":
            assert re.search(
                r'\bselect\s+"?id"?\s*,\s*"?region"?\s*,\s*"?amount"?\s+from\b',
                publication["sql"],
                re.IGNORECASE,
            ), publication["sql"]
            assert receipt["bound_region"][name]["field_id"] == source["field_ids"]["region"]


def verify_after(group, before, after):
    for name, original in before["views"].items():
        retained = after["views"][name]
        # A failed REFRESH can record a diagnostic marker in the S properties.
        # Compare the public definition, the S snapshot and its exact publication.
        for key in original.keys() - {"storage_metadata_location"}:
            assert retained[key] == original[key], (name, key, original[key], retained[key])
    if group == "missing":
        assert after["source"] is None and after["control"] is None
    elif group == "rewrite":
        replacement = after["source"]
        assert replacement is not None and replacement["snapshot"] > 0
        assert replacement["uuid"] != before["source"]["uuid"]
    else:
        assert after["bound_region"] == before["bound_region"]
        for role in ("source", "control"):
            original, current = before[role], after[role]
            assert current["uuid"] == original["uuid"]
            assert current["snapshot"] == original["snapshot"]
            assert current["schema_id"] != original["schema_id"]
            remaining = dict(original["field_ids"])
            del remaining["region"]
            assert current["field_ids"] == remaining


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=VIEWS)
    parser.add_argument("stage", choices=("before", "after"))
    parser.add_argument("uri")
    parser.add_argument("namespace")
    args = parser.parse_args()
    receipt_dir = (
        Path(__file__).resolve().parents[4]
        / "logs" / "experiments" / "blk2-source-ddl" / args.namespace
    )
    if args.stage == "before":
        receipt_dir.mkdir(parents=True)
    receipt = take_receipt(args.group, args.uri, args.namespace)
    with (receipt_dir / f"{args.stage}.json").open("x") as output:
        json.dump(receipt, output, indent=2)
        output.write("\n")
    if args.stage == "before":
        verify_before(args.group, args.namespace, receipt)
    else:
        verify_after(args.group, json.loads((receipt_dir / "before.json").read_text()), receipt)
    print("MV_SOURCE_DDL_RECEIPT")


if __name__ == "__main__":
    main()
