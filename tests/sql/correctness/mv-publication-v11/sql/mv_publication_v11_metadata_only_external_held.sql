-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @sequential=true
-- @order_sensitive=true
-- @tags=mv,iceberg,rest,minio,storage-contract,concurrency
-- The external REST request freezes its original main condition at the
-- post-requirements service boundary. A filtered source change causes an
-- MV metadata-only publication with a new P and no changed target files;
-- that publication must defeat the frozen external request at JDBC CAS.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
    k VARCHAR, v BIGINT, cold_a VARBINARY, cold_b VARBINARY
) WITH (format_version = 3);
-- Keep 24 MiB of distinct digest bytes outside the tiny append window.
-- The complete source remains more expensive without changing the MV rows.
INSERT INTO ice_rest.ns_${uuid0}.fact
SELECT 'cold', -n, sha512(to_utf8(CAST(n AS VARCHAR))),
       sha512(to_utf8('second-' || CAST(n AS VARCHAR)))
FROM TABLE(sequence(1, 196608)) AS cold(n);
INSERT INTO ice_rest.ns_${uuid0}.fact (k, v) VALUES ROW('east', 10);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW target_mv AS SELECT k, v FROM fact WHERE v > 0;
REFRESH MATERIALIZED VIEW target_mv;

-- query 2
-- @skip_result_check=true
-- The admitted append computation must produce a metadata-only publication.
-- @result_contains=MV refresh: AppendOnly
-- @result_contains=MV optimizer cost AppendOnly:
-- @result_contains=MV optimizer cost FullReplace:
INSERT INTO fact (k, v) VALUES ROW('west', -1);
EXPLAIN REFRESH MATERIALIZED VIEW target_mv;

-- query 3
-- @result_contains=MV_EXTERNAL_REQUEST_FROZEN
shell: set -eu
rest_uri='${iceberg_rest_uri}'
request_file="${TMPDIR:-/tmp}/novarocks-mv-frozen-main-${uuid0}.json"
curl --silent --show-error --fail \
  "$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" "$rest_uri" 'ns_${uuid0}' 'target_mv')" \
  | python3 -c '
import json
import sys

metadata = json.load(sys.stdin)["metadata"]
snapshot = metadata["current-snapshot-id"]
if not isinstance(snapshot, int) or snapshot <= 0:
    sys.exit(f"expected a published main snapshot, got {snapshot!r}")
request = {
    "requirements": [
        {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": snapshot},
        {"type": "assert-table-uuid", "uuid": metadata["table-uuid"]},
    ],
    "updates": [{"action": "set-properties", "updates": {"uea7.frozen-external-main": "stale"}}],
}
with open(sys.argv[1], "w", encoding="utf-8") as output:
    json.dump(request, output)
print("MV_EXTERNAL_REQUEST_FROZEN", snapshot)
' \
      "$request_file"

-- query 4
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.target_mv,publications=2,slot-changes=0,metadata-only-last=true,failed-table-commits=1,full-refreshes=1,view=true
-- @publication_service_hold=ns_${uuid0}.target_mv,actor=shell
-- @publication_catalog_concurrent_shell=request_file="${TMPDIR:-/tmp}/novarocks-mv-frozen-main-${uuid0}.json"; response_file="${TMPDIR:-/tmp}/novarocks-mv-frozen-main-${uuid0}.response.json"; status="$(curl --silent --show-error --output "$response_file" --write-out '%{http_code}' --request POST --header 'Content-Type: application/json' --data-binary "@$request_file" "$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" "${iceberg_rest_uri}" 'ns_${uuid0}' 'target_mv')")"; if [ "$status" != 409 ]; then printf 'frozen external status=%s\n' "$status" >&2; python3 -c 'import json,sys; body=json.load(open(sys.argv[1])); print(str(body.get("error", {}).get("message", "unexpected success"))[:400], file=sys.stderr)' "$response_file"; exit 1; fi
USE ice_rest.ns_${uuid0};
REFRESH MATERIALIZED VIEW target_mv;

-- query 5
-- @result_contains=MV_FROZEN_EXTERNAL_REJECTED
shell: set -eu
rest_uri='${iceberg_rest_uri}'
request_file="${TMPDIR:-/tmp}/novarocks-mv-frozen-main-${uuid0}.json"
response_file="${TMPDIR:-/tmp}/novarocks-mv-frozen-main-${uuid0}.response.json"
curl --silent --show-error --fail \
  "$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" "$rest_uri" 'ns_${uuid0}' 'target_mv')" \
  | python3 -c '
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    request = json.load(source)
with open(sys.argv[2], encoding="utf-8") as source:
    response = json.load(source)
metadata = json.load(sys.stdin)["metadata"]
assert metadata["table-uuid"] == request["requirements"][1]["uuid"], "MV storage UUID changed"
expected = request["requirements"][0]["snapshot-id"]
actual = metadata["current-snapshot-id"]
message = response["error"]["message"]
if actual == expected or f"expected id {expected} != {actual}" not in message:
    sys.exit(f"frozen main condition was not rejected: expected={expected}, actual={actual}, error={message}")
if "uea7.frozen-external-main" in metadata["properties"]:
    sys.exit("stale external mutation changed target properties")
if len(metadata["snapshots"]) != 3:
    sys.exit("stale external mutation changed target snapshot count")
print("MV_FROZEN_EXTERNAL_REJECTED", expected, actual)
' \
      "$request_file" "$response_file"
rm -f "$request_file" "$response_file"

-- query 6
SELECT k, v FROM target_mv ORDER BY k;

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW target_mv;
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP SCHEMA ice_rest.ns_${uuid0};

-- query 8
-- @cleanup=true
-- @skip_result_check=true
shell: rm -f "${TMPDIR:-/tmp}/novarocks-mv-frozen-main-${uuid0}.json" "${TMPDIR:-/tmp}/novarocks-mv-frozen-main-${uuid0}.response.json"
