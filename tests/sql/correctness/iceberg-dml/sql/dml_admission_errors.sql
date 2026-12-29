-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information regarding copyright
-- ownership.  The ASF licenses this file to you under the Apache License,
-- Version 2.0.

-- SQLP-5 syntax and DML admission failures use the original Trino wire.
-- @db=${case_db}

-- query 1
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
DELETE FROM;

-- query 2
-- @non_trino=Trino refuses this with DUPLICATE_COLUMN_NAME.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE OR REPLACE TABLE sqlp5_duplicate_column (id INT, id BIGINT);

-- query 3
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
UPDATE sqlp5_reject_target SET target.id = 1;

-- query 4
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
MERGE INTO sqlp5_reject_target target USING sqlp5_reject_source source ON target.id = source.id
WHEN MATCHED THEN DELETE
WHEN MATCHED THEN DELETE;

-- query 5
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CREATE TEMPORARY TABLE sqlp5_reject_target (id INT);

-- query 6
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CREATE TABLE sqlp5_reject_target (id INT) ENGINE = olap;

-- query 7
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CREATE TABLE sqlp5_reject_target (id INT) ORDER BY (id);

-- query 8
-- @non_trino=Trino refuses this with NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE OR REPLACE TABLE ice_rest.reject_ns.t AS SELECT CAST(1 AS bigint) AS id;

-- query 9
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CREATE EXTERNAL TABLE reject_table (id integer);

-- query 10
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CREATE TABLE reject_table (id integer) DISTRIBUTED BY HASH(id) BUCKETS 1;

-- query 11
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
CREATE TABLE reject_table LIKE stable_source;

-- query 12
-- @skip_result_check=true
CREATE SCHEMA "ice_rest".reject_ns;
CREATE TABLE "ice_rest".reject_ns.target (id INT) WITH (format_version = 2);
INSERT INTO "ice_rest".reject_ns.target VALUES (7), (8);

-- query 13
-- @skip_result_check=true
-- @expect_update_count=2
DELETE FROM "ice_rest".reject_ns.target
WHERE id IN (SELECT id FROM "ice_rest".reject_ns.target);

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS "ice_rest".reject_ns.target;
DROP SCHEMA IF EXISTS "ice_rest".reject_ns;
