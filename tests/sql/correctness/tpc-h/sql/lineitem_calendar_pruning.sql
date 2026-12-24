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

-- The date field is Iceberg field 11 in the READY TPC-H schema.
-- Require a selective layout without depending on the producer's file count.

-- query 1
SELECT count(*) FILTER (WHERE f.lower_bounds."11" < DATE '1996-01-01'
                    AND f.upper_bounds."11" >= DATE '1995-01-01') BETWEEN 1 AND count(*) - 1 AS selective,
       sum(record_count) AS records
FROM "lineitem$files" f WHERE content = 0;

-- query 2
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum>0
SELECT count(*) AS shipped, sum(l_extendedprice) AS total
FROM lineitem WHERE year(l_shipdate) = 1995;

-- query 3
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum>0
SELECT count(*) AS shipped, sum(l_extendedprice) AS total
FROM lineitem WHERE l_shipdate >= DATE '1995-01-01' AND l_shipdate < DATE '1996-01-01';

-- query 4
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'RewriteCalendarPreimage';
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 5
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum>0
SELECT count(*) AS shipped, sum(l_extendedprice) AS total
FROM lineitem WHERE year(l_shipdate) = 1995;

-- query 6
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;
