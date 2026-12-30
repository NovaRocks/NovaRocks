-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership. The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License. You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @order_sensitive=true
-- @sequential=true

-- query 1
-- @result_contains=UEA4G_FIXTURE_OK
shell: set -eu
repo="${NOVAROCKS_WORKSPACE_ROOT:-.}"
mkdir -p "$repo/logs/orc"
receipt_dir="$(mktemp -d "$repo/logs/orc/nested-${uuid0}-XXXXXX")"
"$repo/tests/sql/fixtures/iceberg-delete-applicability/run.sh" --mode orc-nested --namespace ${case_db} --prefix o_${uuid0} --output "$receipt_dir"

-- query 2
SELECT id, buyer, items, counts FROM ice_rest_add_files.${case_db}.o_${uuid0}_nested ORDER BY id;

-- query 3
SELECT id, buyer.display_name AS display_name, buyer.city AS city, buyer.tier AS tier
FROM ice_rest_add_files.${case_db}.o_${uuid0}_nested ORDER BY id;

-- query 4
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_nested WHERE buyer.city = 'CN' ORDER BY id;

-- query 5
SELECT id, buyer.city AS city, items FROM ice_rest_add_files.${case_db}.o_${uuid0}_nested
FOR VERSION AS OF 'original' ORDER BY id;

-- query 6
SELECT id FROM ice_rest_add_files.${case_db}.o_${uuid0}_nested FOR VERSION AS OF 'original'
WHERE buyer.city = 'CN' ORDER BY id;

-- query 7
-- @cleanup=true
-- @result_contains=ORC_CLEANUP_OK
shell: set -eu
cleanup="$(mktemp)"
trap 'rm -f "$cleanup"' EXIT
cat >"$cleanup" <<'EOSQL'
DROP TABLE IF EXISTS ice_rest.${case_db}.o_${uuid0}_nested PURGE;
EOSQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$cleanup"
echo ORC_CLEANUP_OK
