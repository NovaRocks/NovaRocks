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
-- @tags=mv,iceberg,view-capability

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest_stock.mv_requires_storage_${uuid0};
CREATE TABLE ice_rest_stock.mv_requires_storage_${uuid0}.fact (id BIGINT)
WITH (format_version = 3);

-- query 2
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=Catalog does not support
CREATE MATERIALIZED VIEW ice_rest_stock.mv_requires_storage_${uuid0}.must_not_create AS
SELECT count(*) AS rows_in FROM ice_rest_stock.mv_requires_storage_${uuid0}.fact;

-- query 3
-- @result_contains=STOCK_REST_HAS_NO_MV_OBJECTS
shell: set -eu
python3 - '${iceberg_rest_stock_uri}' 'mv_requires_storage_${uuid0}' <<'PYTHON'
import json, sys
from urllib.request import urlopen

base = f"{sys.argv[1]}/v1/namespaces/{sys.argv[2]}"
def load(suffix):
    with urlopen(f"{base}/{suffix}", timeout=15) as response:
        return json.load(response)
assert [item["name"] for item in load("tables")["identifiers"]] == ["fact"]
assert load("views")["identifiers"] == []
print("STOCK_REST_HAS_NO_MV_OBJECTS")
PYTHON

-- query 4
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest_stock.mv_requires_storage_${uuid0}.fact;
DROP SCHEMA IF EXISTS ice_rest_stock.mv_requires_storage_${uuid0};
