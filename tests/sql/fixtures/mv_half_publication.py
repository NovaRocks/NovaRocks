# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0.

"""Install one damaged native publication and compare exact REST observations."""

import argparse
import base64
import json
from pathlib import Path
import sys
from urllib.parse import quote
from urllib.request import Request, urlopen

sys.dont_write_bytecode = True
from mv_view_storage import storage_target

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "correctness" / "materialized-view"))
from mv_public_view_read_receipts import unrestricted_inputs

PUBLICATION = "novarocks.doc.v2.record.novarocks.mv~publication"
REFRESH_STATE = "refresh-state"
ROOT = "novarocks.doc.v2.root.novarocks.mv"
DOCUMENT = "novarocks.doc.v2.rev."
DAMAGE = ("standard-only", "private-only", "truncated", "wrong-source")
SOURCE = "half_pair_source"


def request_json(url, value=None):
    body = None if value is None else json.dumps(value).encode("utf-8")
    headers = {} if value is None else {"Content-Type": "application/json"}
    with urlopen(Request(url, data=body, headers=headers), timeout=30) as response:
        return json.load(response)


def metadata_receipt(response):
    return {key: response[key] for key in ("metadata-location", "metadata")}


def capture(namespace_url, view, storage):
    tables = f"{namespace_url}/tables"
    listing = request_json(tables)
    assert not listing.get("next-page-token"), "The fixture table inventory was truncated"
    assert {entry["name"] for entry in listing["identifiers"]} == {SOURCE, storage}, listing
    return {
        "view": metadata_receipt(request_json(f"{namespace_url}/views/{quote(view, safe='')}")),
        "storage": metadata_receipt(request_json(f"{tables}/{quote(storage, safe='')}")),
        "source": metadata_receipt(request_json(f"{tables}/{SOURCE}")),
    }


def history(metadata):
    return {item["snapshot-id"]: item for item in metadata["snapshots"]}


def main_snapshot(metadata):
    head = metadata["current-snapshot-id"]
    assert metadata["refs"]["main"]["snapshot-id"] == head
    return history(metadata)[head]


def binding_documents(metadata):
    properties = metadata["properties"]
    root = properties[ROOT]
    binding = json.loads(properties[DOCUMENT + root])
    assert binding["id"] == root
    assert binding["format"] == {"owner": "novarocks.mv", "name": "binding", "version": 8}
    refs = {ref["rel"]: ref["id"] for ref in binding["refs"]}
    assert set(refs) == {"interpretation", "mapping"}, refs
    referenced = {role: json.loads(properties[DOCUMENT + digest]) for role, digest in refs.items()}
    for role, version in (("interpretation", 5), ("mapping", 1)):
        document = referenced[role]
        assert document["id"] == refs[role] and document["name"] == role
        assert document["format"]["version"] == version, document
    return binding, referenced


def paired(capture_result, namespace, expected_rows):
    view = capture_result["view"]["metadata"]
    storage = capture_result["storage"]["metadata"]
    source = capture_result["source"]["metadata"]
    summary = main_snapshot(storage)["summary"]
    frame, root, payload = summary[PUBLICATION].split(".")
    assert frame == "2" and root == storage["properties"][ROOT]
    payload = base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
    assert payload[0] == 9, "Expected compact non-aggregate P"
    assert int.from_bytes(payload[17:25], "big") == expected_rows
    state = json.loads(summary[REFRESH_STATE])
    assert state["view-version-id"] == view["current-version-id"]
    assert state["refresh-start-timestamp-ms"] > 0
    occurrence, = state["source-states"]
    assert occurrence == {
        "type": "table",
        "catalog": "ice_rest",
        "namespace": [namespace],
        "name": SOURCE,
        "uuid": source["table-uuid"],
        "ref": "main",
        "snapshot-id": occurrence["snapshot-id"],
    }, occurrence
    assert state["view-uuid"] == view["view-uuid"]
    assert occurrence["snapshot-id"] in history(source)
    assert payload[25:] == unrestricted_inputs([occurrence["snapshot-id"]])
    return payload[1:17], occurrence["snapshot-id"]


def corrupt(namespace_url, view, storage, namespace, evidence, damage, rows):
    before = capture(namespace_url, view, storage)
    baseline = before["storage"]["metadata"]
    _, original_source = paired(before, namespace, rows)
    assert original_source != main_snapshot(before["source"]["metadata"])["snapshot-id"]
    parent = main_snapshot(baseline)
    snapshot_id = max(history(baseline)) + 1
    summary = {key: value for key, value in parent["summary"].items() if key.startswith("total-")}
    summary.update({
        "operation": "append",
        "added-data-files": "0",
        "added-delete-files": "0",
        "added-records": "0",
    })
    if damage != "private-only":
        summary[REFRESH_STATE] = parent["summary"][REFRESH_STATE]
    if damage != "standard-only":
        summary[PUBLICATION] = parent["summary"][PUBLICATION]
    if damage == "truncated":
        # Keep a canonical frame but truncate the fixed row count after seven bytes.
        version, root, content = summary[PUBLICATION].split(".")
        payload = base64.urlsafe_b64decode(content + "=" * (-len(content) % 4))
        short = base64.urlsafe_b64encode(payload[:24]).decode("ascii").rstrip("=")
        summary[PUBLICATION] = f"{version}.{root}.{short}"
    elif damage == "wrong-source":
        state = json.loads(summary[REFRESH_STATE])
        occurrence, = state["source-states"]
        assert occurrence["uuid"] != baseline["table-uuid"]
        occurrence["uuid"] = baseline["table-uuid"]
        summary[REFRESH_STATE] = json.dumps(state, separators=(",", ":"))
    snapshot = {
        "snapshot-id": snapshot_id,
        "parent-snapshot-id": parent["snapshot-id"],
        "sequence-number": baseline["last-sequence-number"] + 1,
        "timestamp-ms": max(baseline["last-updated-ms"], parent["timestamp-ms"]) + 1,
        "manifest-list": parent["manifest-list"],
        "schema-id": baseline["current-schema-id"],
        "summary": summary,
    }
    if baseline["format-version"] == 3:
        snapshot.update({"first-row-id": baseline["next-row-id"], "added-rows": 0})
    commit = {
        "requirements": [
            {"type": "assert-table-uuid", "uuid": baseline["table-uuid"]},
            {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent["snapshot-id"]},
        ],
        "updates": [
            {"action": "add-snapshot", "snapshot": snapshot},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot_id},
        ],
    }
    save(evidence, "intact", before)
    save(evidence, "commit", commit)
    request_json(f"{namespace_url}/tables/{quote(storage, safe='')}", commit)
    bad = capture(namespace_url, view, storage)
    save(evidence, "half-pair", bad)
    current = bad["storage"]["metadata"]
    assert bad["view"] == before["view"] and bad["source"] == before["source"]
    assert current["table-uuid"] == baseline["table-uuid"]
    assert binding_documents(current) == binding_documents(baseline)
    assert current["properties"] == baseline["properties"]
    assert set(history(current)) == {*history(baseline), snapshot_id}
    bad_head = main_snapshot(current)
    assert bad_head["snapshot-id"] == snapshot_id
    assert bad_head["parent-snapshot-id"] == parent["snapshot-id"]
    assert bad_head["manifest-list"] == parent["manifest-list"]
    for key in (PUBLICATION, REFRESH_STATE):
        assert bad_head["summary"].get(key) == summary.get(key)
    print("MV_HALF_PAIR_INSTALLED")


def verify(phase, namespace_url, view, storage, namespace, evidence, rows):
    half = json.loads((evidence / "half-pair.json").read_text(encoding="utf-8"))
    current = capture(namespace_url, view, storage)
    save(evidence, phase, current)
    assert current["source"] == half["source"]
    if phase == "unchanged":
        assert current == half, "Rejected or read-only operation changed the lake"
        print("MV_HALF_PAIR_READS_AND_REFRESH_LEFT_LAKE_UNCHANGED")
        return

    assert current["view"]["metadata"]["view-uuid"] != half["view"]["metadata"]["view-uuid"]
    after = current["storage"]["metadata"]
    assert after["table-uuid"] != half["storage"]["metadata"]["table-uuid"]
    binding_documents(after)
    head = main_snapshot(after)
    delete = history(after)[head["parent-snapshot-id"]]
    assert not delete.get("parent-snapshot-id")
    assert delete["summary"]["operation"] == "delete" and head["summary"]["operation"] == "append"
    assert REFRESH_STATE not in delete["summary"] and PUBLICATION not in delete["summary"]
    original = json.loads((evidence / "intact.json").read_text(encoding="utf-8"))
    original_id, _ = paired(original, namespace, rows)
    new_id, new_source = paired(current, namespace, rows + 1)
    assert new_id != original_id
    assert new_source == main_snapshot(current["source"]["metadata"])["snapshot-id"]
    print("MV_HALF_PAIR_REBUILT_WITH_PAIRED_RECORDS")


def save(evidence, stage, value):
    evidence.mkdir(parents=True, exist_ok=True)
    path = evidence / f"{stage}.json"
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("corrupt", "unchanged", "rebuilt"))
    parser.add_argument("rest")
    parser.add_argument("namespace")
    parser.add_argument("view")
    parser.add_argument("evidence", type=Path)
    parser.add_argument("damage", choices=DAMAGE)
    parser.add_argument("rows", type=int)
    args = parser.parse_args()
    namespace_url, storage = storage_target(args.rest, args.namespace, args.view)
    values = (namespace_url, args.view, storage, args.namespace, args.evidence / args.damage)
    if args.phase == "corrupt":
        corrupt(*values, args.damage, args.rows)
    else:
        verify(args.phase, *values, args.rows)


if __name__ == "__main__":
    main()
