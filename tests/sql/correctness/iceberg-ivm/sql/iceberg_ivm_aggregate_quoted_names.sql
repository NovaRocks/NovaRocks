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
-- Test Point: Quotes, case and the prefix system.builtin do not hide an
-- aggregate from the incremental refresh.
-- Method: Append one row to a table with a large unchanged file, so that the
-- incremental plan is the cheaper one, and compare the published groups.
-- An exact decimal keeps SUM reversible.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount DECIMAL(20,0),
  ballast VARBINARY
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};
INSERT INTO fact (id, region, amount) VALUES
  ROW(1, 'east', 10),
  ROW(2, 'west', 7);
INSERT INTO fact (id, region, amount, ballast)
SELECT n + 100, 'cold', CAST(NULL AS DECIMAL(20,0)), sha512(to_utf8(CAST(n AS VARCHAR)))
FROM TABLE(sequence(1, 196608)) AS cold(n);
CREATE MATERIALIZED VIEW quoted_mv_${uuid0} AS
SELECT region, "Count"(*) AS c, "sum"(amount) AS s, system.builtin."COUNT"(amount) AS n
FROM fact
GROUP BY region;
REFRESH MATERIALIZED VIEW quoted_mv_${uuid0};

-- query 2
SELECT region, c, s, n FROM quoted_mv_${uuid0} ORDER BY region;

-- query 3
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(5, 'east', 100, NULL);

-- query 4
-- @skip_result_check=true
-- @result_contains=MV refresh: AggregateIncremental
EXPLAIN REFRESH MATERIALIZED VIEW quoted_mv_${uuid0};

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW quoted_mv_${uuid0};

-- query 6
-- @imv_equivalence_check=quoted_mv_${uuid0}
SELECT region, c, s, n FROM quoted_mv_${uuid0} ORDER BY region;

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW quoted_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact;
DROP SCHEMA ice_rest.ns_${uuid0};
