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

-- @order_sensitive=true
-- Test Point: Iceberg-backed MV repartition supports projection/filter,
-- aggregate, and join full rebuild shapes while preserving post-repartition refresh.
-- Method: Repartition a projection/filter MV, an aggregate MV, and a join MV
-- from one target partition spec to another, then verify visible results match
-- a full recompute. Keep one unsupported shape assertion with a concrete
-- UnsupportedRepartitionShape error.
-- Scope: Iceberg target MV, repartition, operation lifecycle, full rebuild,
-- post-repartition incremental refresh for projection/filter.

-- Use an exact decimal input for reversible SUM and rollup. Checked BIGINT partial sums cannot be reassociated.
-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0),
  category VARCHAR
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 'east', 10, 'books'),
  ROW(2, 'west', 20, 'games'),
  ROW(3, 'east', 30, 'books'),
  ROW(4, 'north', 5, 'games');
CREATE MATERIALIZED VIEW pf_repart_mv_${uuid0} WITH (partitioning = ARRAY['bucket(id, 4)']) AS SELECT id, region, amount, category
FROM ice_rest.ns_${uuid0}.orders
WHERE amount >= 10;
REFRESH MATERIALIZED VIEW pf_repart_mv_${uuid0};

-- query 3
SELECT id, region, amount, category
FROM pf_repart_mv_${uuid0}
ORDER BY id;

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(5, 'west', 40, 'toys'),
  ROW(6, 'south', 8, 'toys');
DELETE FROM ice_rest.ns_${uuid0}.orders WHERE id = 1;
REFRESH MATERIALIZED VIEW pf_repart_mv_${uuid0};

-- query 5
SELECT id, region, amount, category
FROM pf_repart_mv_${uuid0}
ORDER BY id;

-- query 6
-- @skip_result_check=true
ALTER MATERIALIZED VIEW pf_repart_mv_${uuid0} SET PROPERTIES partitioning = ARRAY['truncate(region, 2)'];

-- query 7
SELECT id, region, amount, category
FROM pf_repart_mv_${uuid0}
ORDER BY id;

-- query 8
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(7, 'east', 70, 'books'),
  ROW(8, 'north', 1, 'games');
DELETE FROM ice_rest.ns_${uuid0}.orders WHERE id = 3;
REFRESH MATERIALIZED VIEW pf_repart_mv_${uuid0};

-- query 9
SELECT id, region, amount, category
FROM pf_repart_mv_${uuid0}
ORDER BY id;

-- query 10
SELECT id, region, amount, category
FROM ice_rest.ns_${uuid0}.orders
WHERE amount >= 10
ORDER BY id;

-- query 11
-- @skip_result_check=true
CREATE MATERIALIZED VIEW agg_repart_mv_${uuid0} WITH (partitioning = ARRAY['region']) AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.orders
GROUP BY region;
REFRESH MATERIALIZED VIEW agg_repart_mv_${uuid0};

-- query 12
-- @skip_result_check=true
ALTER MATERIALIZED VIEW agg_repart_mv_${uuid0} SET PROPERTIES partitioning = ARRAY['truncate(region, 2)'];

-- query 13
SELECT region, c, s
FROM agg_repart_mv_${uuid0}
ORDER BY region;

-- query 14
SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.orders
GROUP BY region
ORDER BY region;

-- query 15
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.customers (
  customer_id BIGINT NOT NULL,
  region VARCHAR
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.customers VALUES
  ROW(10, 'east'),
  ROW(20, 'west'),
  ROW(30, 'north');
CREATE TABLE ice_rest.ns_${uuid0}.join_orders (
  id BIGINT NOT NULL,
  customer_id BIGINT,
  amount DECIMAL(20,0)
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.join_orders VALUES
  ROW(101, 10, 100),
  ROW(102, 20, 200),
  ROW(103, 10, 300);
CREATE MATERIALIZED VIEW join_repart_mv_${uuid0} WITH (partitioning = ARRAY['region']) AS SELECT o.id, c.region, o.amount
FROM ice_rest.ns_${uuid0}.join_orders o
JOIN ice_rest.ns_${uuid0}.customers c
  ON o.customer_id = c.customer_id;
REFRESH MATERIALIZED VIEW join_repart_mv_${uuid0};
ALTER MATERIALIZED VIEW join_repart_mv_${uuid0} SET PROPERTIES partitioning = ARRAY['truncate(region, 2)'];

-- query 16
SELECT id, region, amount
FROM join_repart_mv_${uuid0}
ORDER BY id;

-- query 17
SELECT o.id, c.region, o.amount
FROM ice_rest.ns_${uuid0}.join_orders o
JOIN ice_rest.ns_${uuid0}.customers c
  ON o.customer_id = c.customer_id
ORDER BY o.id;

-- query 18
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.orders_extra (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0),
  category VARCHAR
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders_extra VALUES
  ROW(201, 'east', 11, 'books'),
  ROW(202, 'west', 22, 'games');
CREATE MATERIALIZED VIEW unsupported_repart_mv_${uuid0} WITH (partitioning = ARRAY['region']) AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.orders
GROUP BY region
UNION ALL
SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.orders_extra
GROUP BY region;
REFRESH MATERIALIZED VIEW unsupported_repart_mv_${uuid0};

-- query 19
-- @expect_error=UnsupportedRepartitionShape
ALTER MATERIALIZED VIEW unsupported_repart_mv_${uuid0} SET PROPERTIES partitioning = ARRAY['truncate(region, 2)'];

-- query 20
-- @result_contains=MV_AGGREGATE_REPARTITION_COMMITTED
shell: set -eu
target="$(python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_view_storage.py" "${iceberg_rest_uri}" 'ns_${uuid0}' 'agg_repart_mv_${uuid0}')"
metadata="$(mktemp)"
trap 'rm -f "$metadata"' EXIT
curl --silent --show-error --fail "$target" > "$metadata"
python3 - "$metadata" <<'PYTHON'
import json
import sys

with open(sys.argv[1]) as source:
    metadata = json.load(source)["metadata"]
specs = {spec["spec-id"]: spec for spec in metadata["partition-specs"]}
default = specs[metadata["default-spec-id"]]
assert [field["transform"] for field in default["fields"]] == ["truncate[2]"], default
assert any(
    spec_id != default["spec-id"]
    and [field["transform"] for field in spec["fields"]] == ["identity"]
    for spec_id, spec in specs.items()
), specs
snapshots = {s["snapshot-id"]: s for s in metadata["snapshots"]}
head = metadata["refs"]["main"]["snapshot-id"]
assert head == metadata["current-snapshot-id"]
replacement = snapshots[head]
previous = snapshots[replacement["parent-snapshot-id"]]
assert replacement["summary"]["operation"] == "overwrite"
assert previous["summary"]["operation"] == "append"
assert replacement["sequence-number"] == previous["sequence-number"] + 1
assert set(snapshots) == {previous["snapshot-id"], head}
for snapshot in (previous, replacement):
    assert snapshot["summary"]["novarocks.doc.v2.record.novarocks.mv~publication"]
    assert snapshot["summary"]["refresh-state"]
print("MV_AGGREGATE_REPARTITION_COMMITTED")
PYTHON

-- query 21
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.unsupported_repart_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.join_repart_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.agg_repart_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.pf_repart_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.join_orders;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.customers;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders_extra;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
