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
SELECT regexp_extract('foo=123', 'bar=([0-9]+)', 1) AS re_no_match,
       regexp_extract(NULL, 'x', 1) AS re_null_input;

-- query 2
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_hex('ZZ');

-- query 3
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_hex('F');

-- query 4
SELECT to_hex(to_utf8(NORMALIZE(U&'e\0301'))) AS nfc_bytes,
       typeof(chr(128512)) AS chr_type,
       length(CAST('a' AS CHAR(3))) AS char_length_value,
       to_hex(to_utf8(CAST('a' AS CHAR(3)))) AS char_bytes;

-- query 5
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT NORMALIZE(U&'e\0301', nfd);

-- query 6
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT codepoint(CAST('a' AS VARCHAR));

-- query 7
SELECT typeof(concat(CAST('a' AS CHAR(32768)), CAST('b' AS CHAR(32768)))) AS char_concat_type,
       typeof(concat(CAST(NULL AS CHAR(32768)), CAST(NULL AS CHAR(32768)))) AS null_char_concat_type;

-- query 8
-- @expect_trino_error=TYPE_NOT_FOUND,USER_ERROR
SELECT typeof(concat(CAST('a' AS CHAR(32768)), CAST('b' AS CHAR(32769))));

-- query 9
-- @expect_trino_error=TYPE_NOT_FOUND,USER_ERROR
SELECT typeof(concat(CAST(NULL AS CHAR(32768)), CAST(NULL AS CHAR(32769))));

-- query 10
-- @skip_result_check=true
CREATE TABLE ${case_db}.string_reverse_inputs (
    id INTEGER,
    text_value VARCHAR,
    byte_value VARBINARY
) WITH (format_version = 3);

-- query 11
-- @skip_result_check=true
INSERT INTO ${case_db}.string_reverse_inputs VALUES
    (1, U&'a\0301中', X'00FF61'),
    (2, '  é中', X'AA'),
    (3, NULL, NULL);

-- query 12
SELECT id,
       to_hex(to_utf8(reverse(text_value))) AS text_hex,
       to_hex(reverse(byte_value)) AS byte_hex
FROM ${case_db}.string_reverse_inputs
ORDER BY id;
