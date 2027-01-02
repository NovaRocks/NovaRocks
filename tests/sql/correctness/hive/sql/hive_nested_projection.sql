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

-- query 1
SELECT count(customer) AS parents, count(customer.id) AS ids, count(customer.city) AS cities
FROM hive.${hive_schema}.nested_orders;

-- query 2
SELECT seq, customer.city AS city, customer.id AS id, customer.id AS again
FROM hive.${hive_schema}.nested_orders ORDER BY seq;

-- query 3
WITH SESSION hive.projection_pushdown_enabled = false
SELECT seq, customer.city AS city, customer.id AS id, customer.id AS again
FROM hive.${hive_schema}.nested_orders ORDER BY seq;

-- query 4
SELECT seq, cardinality(tags) AS tag_count, cardinality(scores) AS score_count,
       element_at(tags, 2) AS second_tag, element_at(scores, 'x') AS score
FROM hive.${hive_schema}.nested_orders ORDER BY seq;

-- query 5
SELECT customer.id AS id FROM hive_named.${hive_schema}.nested_orders WHERE customer.id IS NOT NULL;
