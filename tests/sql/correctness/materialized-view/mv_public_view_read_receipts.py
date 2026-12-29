# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file to you
# under the Apache License, Version 2.0 (the "License"); you may not use
# this file except in compliance with the License. You may obtain
# a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Inspect a public Iceberg view and its exact storage publication over REST."""

import base64
import json
from pathlib import Path
import sys
from urllib.parse import quote
from urllib.request import urlopen
from uuid import UUID


VIEWS = ("receipt_rows", "receipt_count")
PUBLICATION = "novarocks.doc.v2.record.novarocks.mv~publication"


def member(entries, key, value):
    [entry] = [entry for entry in entries if entry[key] == value]
    return entry


def read_json(base, *path):
    url = "/".join((base.rstrip("/"), *(quote(part, safe="") for part in path)))
    with urlopen(url, timeout=15) as response:
        return json.load(response)


def current_view(base, namespace, name):
    view = read_json(base, "v1", "namespaces", namespace, "views", name)["metadata"]
    return view, member(view["versions"], "version-id", view["current-version-id"])


def trino_sql(version):
    [representation] = [
        entry
        for entry in version["representations"]
        if entry["type"] == "sql" and entry["dialect"] == "trino"
    ]
    assert representation["sql"], representation
    return representation["sql"]


def capture(base, namespace, name, *, storage_namespace=None):
    view, version = current_view(base, namespace, name)
    schema = member(view["schemas"], "schema-id", version["schema-id"])
    storage = version["storage-table"]
    assert storage.get("catalog") is None, storage
    if storage_namespace is None:
        storage_namespace = namespace
    assert storage["namespace"] == [storage_namespace], storage
    assert storage["name"].startswith("__novarocks_mv_storage_"), storage

    table_response = read_json(base, "v1", "namespaces", storage_namespace, "tables", storage["name"])
    table = table_response["metadata"]
    assert view["view-uuid"] != table["table-uuid"], (view["view-uuid"], table["table-uuid"])
    snapshot = table["current-snapshot-id"]
    assert isinstance(snapshot, int) and snapshot != -1, snapshot
    assert snapshot == table["refs"]["main"]["snapshot-id"], table["refs"]
    current = member(table["snapshots"], "snapshot-id", snapshot)
    summary = current["summary"]
    carry = summary.get("novarocks.mv.view-version-carry.v1")
    if carry is not None:
        assert isinstance(carry, str) and carry and summary["operation"] == "append", summary
        for key in ("added-data-files", "deleted-data-files", "added-delete-files",
                    "removed-delete-files", "added-records", "deleted-records"):
            assert int(summary.get(key, 0)) == 0, (key, summary)
    record = summary[PUBLICATION]
    refresh_state = json.loads(summary["refresh-state"])
    assert isinstance(refresh_state["view-version-id"], int), refresh_state
    assert isinstance(refresh_state["refresh-start-timestamp-ms"], int), refresh_state
    assert isinstance(refresh_state["source-states"], list), refresh_state
    assert isinstance(record, str) and record, record
    return {
        "view_uuid": str(UUID(view["view-uuid"])),
        "version": version["version-id"],
        "fields": schema["fields"],
        "sql": trino_sql(version),
        "default_catalog": version.get("default-catalog"),
        "default_namespace": version["default-namespace"],
        "storage_pointer": storage,
        "storage_uuid": str(UUID(table["table-uuid"])),
        "storage_metadata_location": table_response["metadata-location"],
        "storage_snapshot": snapshot,
        "storage_parent": current.get("parent-snapshot-id"),
        "operation": summary["operation"],
        "version_carry": carry,
        "file_totals": {
            name: summary.get(name)
            for name in ("total-records", "total-data-files", "total-delete-files")
        },
        "view_strategy": {
            name: view["properties"].get(name)
            for name in (
                "trino.materialized-view.grace-period",
                "trino.materialized-view.when-stale-behavior",
            )
        },
        "publication_record": record,
        "refresh_state": refresh_state,
    }


def capture_input(base, namespace):
    table_response = read_json(base, "v1", "namespaces", namespace, "tables", "receipt_base")
    source, version = current_view(base, namespace, "receipt_source")
    return {
        "base_uuid": table_response["metadata"]["table-uuid"],
        "base_metadata_location": table_response["metadata-location"],
        "base_snapshot": table_response["metadata"]["current-snapshot-id"],
        "view_uuid": source["view-uuid"],
        "version": version["version-id"],
        "sql": trino_sql(version),
    }


def verify_annotation(before, after):
    assert after["version"] > before["version"], (before["version"], after["version"])
    (previous_column,) = before["fields"]
    (annotated_column,) = after["fields"]
    assert previous_column["name"] == "entries", previous_column
    assert previous_column.get("doc") is None, previous_column
    assert annotated_column == {**previous_column, "doc": "publication receipt"}
    assert after["storage_parent"] == before["storage_snapshot"], after
    assert after["storage_snapshot"] != before["storage_snapshot"], after
    assert after["storage_metadata_location"] != before["storage_metadata_location"], after
    assert after["operation"] == "append" and after["version_carry"], after
    assert before["refresh_state"]["view-version-id"] == before["version"], before
    assert after["refresh_state"] == {
        **before["refresh_state"], "view-version-id": after["version"]
    }, after
    unchanged = before.keys() - {
        "version", "fields", "storage_parent", "storage_snapshot",
        "storage_metadata_location", "operation", "version_carry", "refresh_state",
    }
    for name in sorted(unchanged):
        assert before[name] == after[name], f"annotation changed {name}"


def verify_property_rejection(uri, namespace, phase):
    def names(kind):
        result = read_json(uri, "v1", "namespaces", namespace, kind)
        assert not result.get("next-page-token"), result
        return sorted(entry["name"] for entry in result["identifiers"])

    tables, views = names("tables"), names("views")
    if phase == "empty":
        assert tables == ["orders"] and not views, (tables, views)
        return

    receipt = capture(uri, namespace, "mv_rows")
    assert tables == sorted(["orders", receipt["storage_pointer"]["name"]]), tables
    assert views == ["mv_rows"], views
    directory = Path(__file__).resolve().parents[4] / "logs" / "experiments" / "mv-replace"
    path = directory / f"{namespace}.json"
    if phase == "before":
        directory.mkdir(parents=True, exist_ok=True)
        with path.open("x") as stream:
            json.dump(receipt, stream)
    else:
        assert phase == "after"
        assert json.loads(path.read_text()) == receipt, receipt
        path.unlink()


def unrestricted_inputs(snapshots):
    def encoded(value):
        out = bytearray()
        while value > 127:
            out.append(128 | (value & 127))
            value >>= 7
        out.append(value)
        return bytes(out)

    facts = bytearray()
    for snapshot in snapshots:
        point = b"\x10\x01" if snapshot is None else b"\x08" + encoded(snapshot << 1)
        facts += b"\x0a" + encoded(len(point)) + point
    return bytes(facts) + b"\x12\x02\x18\x00"


def compare_publication(stage, uri, namespace, name, directory):
    """Observe isolated published V/S and, for an aggregate, its single T."""
    def receipt(kind, target):
        response = read_json(uri, "v1", "namespaces", namespace, kind, target)
        return {key: response[key] for key in ("metadata-location", "metadata")}

    view = receipt("views", name)
    v = view["metadata"]
    version = member(v["versions"], "version-id", v["current-version-id"])
    pointer = version["storage-table"]
    assert pointer["namespace"] == [namespace] and not pointer.get("catalog")
    storage = receipt("tables", pointer["name"])
    s = storage["metadata"]
    head = member(s["snapshots"], "snapshot-id", s["current-snapshot-id"])
    assert head["snapshot-id"] == s["refs"]["main"]["snapshot-id"]
    assert head["summary"][PUBLICATION] and head["summary"]["refresh-state"]
    current = {"view": view, "storage": storage}
    listing = read_json(uri, "v1", "namespaces", namespace, "tables")
    assert not listing.get("next-page-token")
    states = [item["name"] for item in listing["identifiers"]
              if item["name"].startswith("__novarocks_mv_state_")]
    version, root, encoded = head["summary"][PUBLICATION].split(".")
    assert version == "2" and root == s["properties"]["novarocks.doc.v2.root.novarocks.mv"]
    payload = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
    assert payload[-2:] == b"\x18\x00"
    if payload[0] == 10:
        assert len(payload) > 33
        state, = states
        current["state"] = receipt("tables", state)
        t = current["state"]["metadata"]
        state_snapshot = int.from_bytes(payload[17:25], "big", signed=True)
        assert state_snapshot == t["current-snapshot-id"] == t["refs"]["main"]["snapshot-id"]
    else:
        assert payload[0] == 9 and len(payload) > 25 and not states
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / f"{stage}.json").open("x", encoding="utf-8") as stream:
        json.dump(current, stream, sort_keys=True, indent=2)
    if stage == "capture":
        return
    before = json.loads((directory / "capture.json").read_text(encoding="utf-8"))
    if stage == "unchanged":
        assert current == before, "A read, rejection or no-op changed the published target"
        return
    assert stage == "replace"
    assert before["view"] == view
    old = before["storage"]["metadata"]
    assert s["table-uuid"] == old["table-uuid"]
    assert head["summary"]["operation"] == "overwrite"
    assert head["parent-snapshot-id"] == old["current-snapshot-id"]
    assert len(s["snapshots"]) == len(old["snapshots"]) + 1
    if "state" in before:
        old_state = before["state"]["metadata"]
        new_state = current["state"]["metadata"]
        assert new_state["table-uuid"] == old_state["table-uuid"]
        assert new_state["current-snapshot-id"] != old_state["current-snapshot-id"]


def main():
    stage, *args = sys.argv[1:]
    if stage in ("capture", "unchanged", "replace"):
        compare_publication(stage, *args)
        print(f"MV_PUBLICATION_{stage.upper()}")
        return
    if stage == "property-rejection":
        verify_property_rejection(*args)
        print("MV_OBJECTS_VERIFIED")
        return
    if stage == "strategy":
        uri, namespace, name, grace, when_stale = args
        view, _ = current_view(uri, namespace, name)
        if grace == "absent":
            assert "trino.materialized-view.grace-period" not in view["properties"]
        else:
            assert view["properties"]["trino.materialized-view.grace-period"] == grace
        assert view["properties"]["trino.materialized-view.when-stale-behavior"] == when_stale
        print("MV_READ_RECEIPTS_STRATEGY")
        return
    uri, namespace = args
    evidence_dir = (
        Path(__file__).resolve().parents[4]
        / "logs" / "experiments" / "uea-7b6" / "read-receipts" / namespace
    )
    receipts = {view: capture(uri, namespace, view) for view in VIEWS}
    assert receipts["receipt_rows"]["storage_uuid"] != receipts["receipt_count"]["storage_uuid"]
    receipts["input"] = capture_input(uri, namespace)
    evidence_dir.mkdir(parents=True, exist_ok=True)
    (evidence_dir / f"{stage}.json").write_text(json.dumps(receipts, indent=2) + "\n")
    if stage == "baseline":
        assert receipts["input"]["sql"].endswith("WHERE id = 1"), receipts["input"]
    elif stage in ("commented", "annotated"):
        baseline = json.loads((evidence_dir / "baseline.json").read_text())
        assert baseline["input"] == receipts["input"], "source changed during annotation"
        assert baseline["receipt_rows"] == receipts["receipt_rows"], "unrelated V/S changed"
        verify_annotation(baseline["receipt_count"], receipts["receipt_count"])
        if stage == "annotated":
            commented = json.loads((evidence_dir / "commented.json").read_text())
            assert commented == receipts, "no-change refresh modified the annotation carry"
    elif stage == "stale":
        annotated = json.loads((evidence_dir / "annotated.json").read_text())
        for view in VIEWS:
            assert annotated[view] == receipts[view], f"base fallback changed {view}'s publication"
        before, after = annotated["input"], receipts["input"]
        for name in ("base_uuid", "base_metadata_location", "base_snapshot", "view_uuid"):
            assert before[name] == after[name], f"changing the view predicate changed {name}"
        assert after["version"] > before["version"], (before["version"], after["version"])
        assert after["sql"].endswith("WHERE id = 2"), after
    else:
        raise ValueError(f"unknown receipt stage {stage}")
    print(f"MV_READ_RECEIPTS_{stage.upper()}")


if __name__ == "__main__":
    main()
