# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0.

"""Exercise property-only REST changes against the owned policy fixture."""

import argparse
import base64
import json
from pathlib import Path
import sys
from urllib.parse import quote
from urllib.request import Request, urlopen

sys.dont_write_bytecode = True
from mv_public_view_read_receipts import capture, read_json, unrestricted_inputs

GRACE = "trino.materialized-view.grace-period"
WHEN = "trino.materialized-view.when-stale-behavior"
VIEW = "policy_mv"
SOURCE = "policy_source"
MALFORMED_GRACE = "NOT-A-DURATION"


def view_response(rest, namespace):
    return read_json(rest, "v1", "namespaces", namespace, "views", VIEW)


def policy(view):
    properties = view["metadata"]["properties"]
    return properties[GRACE], properties[WHEN]


def save(evidence, name, value):
    (evidence / f"{name}.json").write_text(
        json.dumps(value, sort_keys=True, indent=2) + "\n", encoding="utf-8"
    )


def set_policy(rest, namespace, evidence, stage, original, replacement):
    before_v = view_response(rest, namespace)
    before_s = capture(rest, namespace, VIEW)
    assert policy(before_v) == original
    target = "/".join((rest.rstrip("/"), "v1", "namespaces", quote(namespace, safe=""),
                       "views", VIEW))
    updates = dict(zip((GRACE, WHEN), replacement))
    request = {
        "identifier": {"namespace": [namespace], "name": VIEW},
        "requirements": [{"type": "assert-view-uuid", "uuid": before_v["metadata"]["view-uuid"]}],
        "updates": [{"action": "set-properties", "updates": updates}],
    }
    save(evidence, f"{stage}-request", request)
    with urlopen(
        Request(target, json.dumps(request).encode("utf-8"), {"Content-Type": "application/json"}),
        timeout=15,
    ) as response:
        assert response.status == 200
    after_v = view_response(rest, namespace)
    after_s = capture(rest, namespace, VIEW)
    save(evidence, stage, {"view": after_v, "storage": after_s})
    assert after_v["metadata-location"] != before_v["metadata-location"]
    expected_metadata = dict(before_v["metadata"])
    expected_metadata["properties"] = {**expected_metadata["properties"], **updates}
    assert after_v["metadata"] == expected_metadata, "A policy-only write changed public V facts"
    assert after_s == {**before_s, "view_strategy": updates}, "A property-only write changed S"
    print("MV_POLICY_REST_COMMITTED")


def verify_refresh(rest, namespace, evidence, stage, expected_rows):
    before = json.loads((evidence / f"{stage}.json").read_text(encoding="utf-8"))
    view = view_response(rest, namespace)
    storage = capture(rest, namespace, VIEW)
    source = read_json(rest, "v1", "namespaces", namespace, "tables", SOURCE)["metadata"]
    save(evidence, f"{stage}-refreshed", {"view": view, "storage": storage, "source": source})
    prior_s = before["storage"]
    assert view == before["view"], "REFRESH rewrote or repaired the malformed V policy"
    assert storage["storage_pointer"] == prior_s["storage_pointer"]
    assert storage["storage_uuid"] == prior_s["storage_uuid"]
    assert storage["storage_metadata_location"] != prior_s["storage_metadata_location"]
    assert storage["storage_snapshot"] != prior_s["storage_snapshot"]
    assert storage["publication_record"] != prior_s["publication_record"]
    state = storage["refresh_state"]
    assert state["view-version-id"] == view["metadata"]["current-version-id"]
    assert state["source-states"] == [{
        "type": "table", "catalog": "ice_rest", "namespace": [namespace],
        "name": SOURCE, "uuid": source["table-uuid"], "ref": "main",
        "snapshot-id": source["current-snapshot-id"],
    }]
    prior_source, = prior_s["refresh_state"]["source-states"]
    assert prior_source["snapshot-id"] != source["current-snapshot-id"]
    prefix, binding, content = storage["publication_record"].split(".")
    assert prefix == "2" and len(binding) == 64
    payload = base64.urlsafe_b64decode(content + "=" * (-len(content) % 4))
    assert payload[0] == 9
    assert int.from_bytes(payload[17:25], "big") == expected_rows
    assert payload[25:] == unrestricted_inputs([source["current-snapshot-id"]])
    assert int(storage["file_totals"]["total-records"]) == expected_rows
    print("MV_POLICY_INVALID_REFRESH_COMMITTED")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=(
        "bad-grace", "bad-stale", "restore", "grace-refreshed", "stale-refreshed",
    ))
    parser.add_argument("rest")
    parser.add_argument("namespace")
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=True)
    phases = {
        "bad-grace": (("PT0S", "FAIL"), (MALFORMED_GRACE, "FAIL")),
        "bad-stale": ((MALFORMED_GRACE, "FAIL"), ("PT0S", "IGNORE")),
        "restore": (("PT0S", "IGNORE"), ("PT0S", "FAIL")),
    }
    if args.stage in phases:
        set_policy(args.rest, args.namespace, args.evidence, args.stage, *phases[args.stage])
    else:
        phase = "bad-grace" if args.stage == "grace-refreshed" else "bad-stale"
        expected_rows = 4 if phase == "bad-grace" else 5
        verify_refresh(args.rest, args.namespace, args.evidence, phase, expected_rows)


if __name__ == "__main__":
    main()
