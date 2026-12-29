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
-- The schema has 63 ARRAY containers and one INT leaf (logical depth64).
-- Table schema JSON stays inside the SDK manifest decoder's boundary; the
-- ARROW:schema hint still exceeds FlatBuffer's default depth. NULL and
-- non-NULL appends, CTAS and historical reads must preserve the fixed bags.

-- query 1
-- @skip_result_check=true
USE ice_rest.${case_db};
SET SESSION novarocks_enable_materialized_view_rewrite = false;

-- query 2
-- @skip_result_check=true
CREATE TABLE metadata_depth (id BIGINT NOT NULL, deep ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(ARRAY(INTEGER)))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))) WITH (format_version = 3);
INSERT INTO metadata_depth VALUES ROW(1, [[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[-128]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]), ROW(1, [[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[-128]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]), ROW(2, NULL);

-- query 3
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE metadata_depth EXECUTE create_tag(name => 'depth_initial', replace => false, if_not_exists => false);

-- query 4
SELECT id,deep FROM metadata_depth ORDER BY id;

-- query 5
SELECT typeof(deep[1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1][1]) AS leaf_type,COUNT() AS row_count FROM metadata_depth GROUP BY 1;

-- query 6
-- @skip_result_check=true
INSERT INTO metadata_depth(id) VALUES ROW(3);
INSERT INTO metadata_depth(id,deep) VALUES ROW(5,[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[7]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]);
CREATE TABLE metadata_depth_copy AS SELECT id,deep FROM metadata_depth;

-- query 7
SELECT id,deep FROM metadata_depth_copy ORDER BY id;

-- query 8
-- The tagged snapshot keeps the schema with the deep column.
-- @skip_result_check=true
ALTER TABLE metadata_depth DROP COLUMN deep;
INSERT INTO metadata_depth VALUES ROW(4);

-- query 9
SELECT id FROM metadata_depth ORDER BY id;

-- query 10
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT id,deep FROM metadata_depth FOR VERSION AS OF 'depth_initial' ORDER BY id;

-- query 11
-- @skip_trino=The limit comes from the manifest decoder that NovaRocks uses.
-- @expect_error_tier=drift
-- @expect_error=Iceberg schema JSON exceeds 127 container levels
CREATE TABLE metadata_depth_rejected (id BIGINT,deep ROW(n1 ROW(n2 ROW(n3 ROW(n4 ROW(n5 ROW(n6 ROW(n7 ROW(n8 ROW(n9 ROW(n10 ROW(n11 ROW(n12 ROW(n13 ROW(n14 ROW(n15 ROW(n16 ROW(n17 ROW(n18 ROW(n19 ROW(n20 ROW(n21 ROW(n22 ROW(n23 ROW(n24 ROW(n25 ROW(n26 ROW(n27 ROW(n28 ROW(n29 ROW(n30 ROW(n31 ROW(n32 ROW(n33 ROW(n34 ROW(n35 ROW(n36 ROW(n37 ROW(n38 ROW(n39 ROW(n40 ROW(n41 ROW(n42 ROW(n43 ROW(n44 ROW(n45 ROW(n46 ROW(n47 ROW(n48 ROW(n49 ROW(n50 ROW(n51 ROW(n52 ROW(n53 ROW(n54 ROW(n55 ROW(n56 ROW(n57 ROW(n58 ROW(n59 ROW(n60 ROW(n61 ROW(n62 ROW(n63 INT))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))));

-- query 12
-- @skip_result_check=true
-- A same-name CREATE without IF NOT EXISTS proves rejection left no table.
CREATE TABLE metadata_depth_rejected (id BIGINT);
DROP TABLE metadata_depth_rejected;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.${case_db}.metadata_depth_rejected ;
DROP TABLE IF EXISTS ice_rest.${case_db}.metadata_depth_copy ;
DROP TABLE IF EXISTS ice_rest.${case_db}.metadata_depth ;
DROP SCHEMA ice_rest.${case_db};
