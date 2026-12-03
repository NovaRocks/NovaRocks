-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0.
--
-- @sequential=true
-- @tags=mv,iceberg,rest,minio,storage-contract
-- Managed MV CREATE publishes metadata at the final explicit or generated
-- location. It owns no snapshot, staged data, or private CTAS metadata.

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0} WITH (location = '${iceberg_rest_warehouse}/a18-default-${uuid0}');

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.fact (k VARCHAR, v BIGINT) WITH (format_version = 3);
-- Admit both MV definitions against a source snapshot with v3 row lineage.
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES ROW('seed', 1);

-- query 4
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.explicit_mv,publications=0,view=true,slot-changes=0,table-commits=1
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW explicit_mv WITH (location = '${iceberg_rest_warehouse}/a18-explicit-${uuid0}') AS SELECT k, v FROM fact;

-- query 5
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.default_mv,publications=0,view=true,slot-changes=0,table-commits=1
CREATE MATERIALIZED VIEW default_mv AS SELECT k, v FROM fact;

-- query 6
-- @result_contains=MV_CREATE_FINAL_LOCATIONS_OK
shell: set -eu
rest='${iceberg_rest_uri}'
storage="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py"
warehouse='${iceberg_rest_warehouse}'
explicit_url="$(python3 "$storage" "$rest" 'ns_${uuid0}' explicit_mv)"
generated_url="$(python3 "$storage" "$rest" 'ns_${uuid0}' default_mv)"
explicit="$(curl --silent --show-error --fail "$explicit_url")"
generated="$(curl --silent --show-error --fail "$generated_url")"
python3 - "$warehouse" '${uuid0}' "${generated_url##*/}" "$explicit" "$generated" <<'PYTHON'
import json
import re
import sys

warehouse, token, storage_name = sys.argv[1:4]
explicit, generated = map(json.loads, sys.argv[4:6])
assert explicit["metadata"]["location"] == f"{warehouse}/a18-explicit-{token}"
generated_prefix = f"{warehouse}/a18-default-{token}/{storage_name}-"
assert re.fullmatch(re.escape(generated_prefix) + r"[0-9a-f]{32}", generated["metadata"]["location"])
for result in explicit, generated:
    metadata = result["metadata"]
    assert result["metadata-location"].startswith(metadata["location"] + "/metadata/")
    assert not metadata["snapshots"]
    assert metadata.get("current-snapshot-id") in (None, -1)
    assert "main" not in metadata.get("refs", {})
print("MV_CREATE_FINAL_LOCATIONS_OK")
PYTHON

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.explicit_mv;
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.default_mv;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.fact;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
