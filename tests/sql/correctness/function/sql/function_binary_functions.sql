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

-- Hex, Base64, UTF-8 and digest operations consume the original byte carrier.

-- query 1
SELECT to_hex(from_hex('aB')) AS hex_bytes,
       to_hex(from_base64('qw==')) AS base64_bytes,
       to_hex(to_utf8('ab')) AS utf8_bytes,
       to_hex(to_utf8('é')) AS multibyte_utf8;

-- query 2
SELECT from_utf8(to_utf8('ab')) AS utf8_roundtrip,
       to_base64(from_hex('ab')) AS base64_roundtrip,
       to_hex(from_base64('/wA=')) AS raw_bytes;

-- query 3
SELECT length(from_hex('')) AS hex_bytes,
       length(from_base64('')) AS base64_bytes,
       length(to_utf8('')) AS utf8_bytes,
       length(to_base64(X'')) AS base64_chars,
       crc32(X'') AS empty_crc32,
       crc32(CAST(NULL AS VARBINARY)) AS null_crc32;

-- query 4
-- Omitted Base64 padding and noncanonical unused bits are accepted by Trino.
SELECT to_hex(from_base64('/w')) AS short_base64,
       to_hex(from_base64('/x==')) AS unused_bits;

-- query 5
SELECT to_hex(md5(X'FF00')) AS md5_hex,
       to_hex(sha256(X'FF00')) AS sha256_hex,
       to_hex(sha512(X'FF00')) AS sha512_hex,
       typeof(md5(X'FF00')) AS md5_type,
       typeof(sha256(X'FF00')) AS sha256_type,
       typeof(sha512(X'FF00')) AS sha512_type,
       crc32(X'FF00') AS crc;

-- query 6
SELECT from_utf8(X'41C0AFEDA080FF42') AS default_replacement,
       from_utf8(X'41C0AFEDA080FF42', '') AS deleted,
       from_utf8(X'41C0AFEDA080FF42', '中') AS text_replacement,
       from_utf8(X'41C0AFEDA080FF42', BIGINT '128512') AS codepoint_replacement,
       to_hex(to_utf8(CAST('é中' AS CHAR(4)))) AS padded_utf8;

-- query 7
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_hex('1');

-- query 8
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_hex('XY');

-- query 9
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_base64('AA=');

-- query 10
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_utf8(X'FF', BIGINT '-1');

-- query 11
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT crc32('é');

-- query 12
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT md5('é');

-- query 13
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT to_base64('é');

-- query 14
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT to_binary('ab', 'hex');

-- query 15
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT from_binary(X'AB', 'hex');

-- query 16
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT HEX(BIGINT '26');

-- query 17
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT UNHEX('ab');

-- query 18
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT sha2('ab', 256);

-- query 19
-- @skip_result_check=true
CREATE TABLE ${case_db}.t0(
    c0 INT,
    c1 VARBINARY,
    c2 VARCHAR(16),
    base32_text VARCHAR(16),
    base64url_text VARCHAR(16)
) WITH (format_version = 3);

-- query 20
-- @skip_result_check=true
INSERT INTO ${case_db}.t0 VALUES
    ROW(1, X'AB01', 'ab01', 'ME=======', '-_8='),
    ROW(2, X'ABAB', 'abab', 'MZXW6', '_x'),
    ROW(3, X'FF00', '/wA=', 'me', '+/8='),
    ROW(4, X'', '', '=====', ''),
    ROW(5, NULL, NULL, NULL, NULL);

-- query 21
SELECT c0, length(c1) AS byte_count, to_hex(c1) AS raw_hex,
       to_hex(to_utf8(from_utf8(c1))) AS decoded_hex,
       to_base64(c1) AS base64, to_hex(from_base64(c2)) AS decoded_base64,
       crc32(c1) AS crc
FROM ${case_db}.t0
ORDER BY c0;

-- query 22
WITH prepared AS (
    SELECT c0, from_base64(c2) AS decoded, c1 AS raw FROM ${case_db}.t0 WHERE c0 >= 3
)
SELECT c0, decoded = raw AS exact_bytes, crc32(decoded) AS crc,
       to_hex(md5(decoded)) AS digest_hex
FROM prepared
ORDER BY c0;

-- query 23
-- The replacement above the Unicode range fails validation even for valid UTF-8.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_utf8(X'41', BIGINT '1114112');

-- query 24
-- ASCII input never needs the replacement, so a negative code point is accepted.
SELECT from_utf8(X'41', BIGINT '-1');

-- query 25
SELECT typeof(sha1(X'0061FF')) AS sha1_type, length(sha1(X'0061FF')) AS sha1_bytes,
       typeof(murmur3(X'0061FF')) AS murmur3_type, length(murmur3(X'0061FF')) AS murmur3_bytes,
       typeof(spooky_hash_v2_32(X'0061FF')) AS spooky_hash_v2_32_type, length(spooky_hash_v2_32(X'0061FF')) AS spooky_hash_v2_32_bytes,
       typeof(spooky_hash_v2_64(X'0061FF')) AS spooky_hash_v2_64_type, length(spooky_hash_v2_64(X'0061FF')) AS spooky_hash_v2_64_bytes,
       typeof(xxhash64(X'0061FF')) AS xxhash64_type, length(xxhash64(X'0061FF')) AS xxhash64_bytes,
       typeof(hmac_md5(X'0061FF', X'00')) AS hmac_md5_type, length(hmac_md5(X'0061FF', X'00')) AS hmac_md5_bytes,
       typeof(hmac_sha1(X'0061FF', X'00')) AS hmac_sha1_type, length(hmac_sha1(X'0061FF', X'00')) AS hmac_sha1_bytes,
       typeof(hmac_sha256(X'0061FF', X'00')) AS hmac_sha256_type, length(hmac_sha256(X'0061FF', X'00')) AS hmac_sha256_bytes,
       typeof(hmac_sha512(X'0061FF', X'00')) AS hmac_sha512_type, length(hmac_sha512(X'0061FF', X'00')) AS hmac_sha512_bytes;

-- query 26
-- @skip_result_check=true
CREATE TABLE ${case_db}.digest_inputs(id INT, payload VARBINARY, key_bytes VARBINARY)
WITH (format_version = 3);

-- query 27
-- @skip_result_check=true
-- A one-byte prefix lets the digest query hash actual binary slices from the table.
INSERT INTO ${case_db}.digest_inputs VALUES
    ROW(0, X'A5', NULL),
    ROW(15, X'A51194179A1DA023A629AC2FB235B83B', NULL),
    ROW(16, X'A51194179A1DA023A629AC2FB235B83BBE', NULL),
    ROW(17, X'A51194179A1DA023A629AC2FB235B83BBE41', NULL),
    ROW(31, X'A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86B', NULL),
    ROW(32, X'A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE', NULL),
    ROW(33, X'A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71', NULL),
    ROW(95,
        from_hex('A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F4'
                    || '77FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD'
                    || '60E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82B'),
        NULL),
    ROW(96,
        from_hex('A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F4'
                    || '77FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD'
                    || '60E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE'),
        NULL),
    ROW(97,
        from_hex('A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F4'
                    || '77FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD'
                    || '60E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31'),
        NULL),
    ROW(191,
        from_hex('A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F4'
                    || '77FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD'
                    || '60E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C6'
                    || '49CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E9114971A9D20A326A92CAF'
                    || '32B538BB3EC144C74ACD50D356D95CDF62E568EB6EF174F77AFD800386098C0F921598'
                    || '1B9E21A427AA2DB033B639BC3FC245C84B'),
        NULL),
    ROW(192,
        from_hex('A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F4'
                    || '77FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD'
                    || '60E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C6'
                    || '49CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E9114971A9D20A326A92CAF'
                    || '32B538BB3EC144C74ACD50D356D95CDF62E568EB6EF174F77AFD800386098C0F921598'
                    || '1B9E21A427AA2DB033B639BC3FC245C84BCE'),
        NULL),
    ROW(193,
        from_hex('A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F4'
                    || '77FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD'
                    || '60E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C6'
                    || '49CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E9114971A9D20A326A92CAF'
                    || '32B538BB3EC144C74ACD50D356D95CDF62E568EB6EF174F77AFD800386098C0F921598'
                    || '1B9E21A427AA2DB033B639BC3FC245C84BCE51'),
        NULL),
    ROW(385,
        from_hex('A51194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F4'
                    || '77FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD'
                    || '60E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C6'
                    || '49CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E9114971A9D20A326A92CAF'
                    || '32B538BB3EC144C74ACD50D356D95CDF62E568EB6EF174F77AFD800386098C0F921598'
                    || '1B9E21A427AA2DB033B639BC3FC245C84BCE51D457DA5DE063E669EC6FF275F87BFE81'
                    || '04870A8D109316991C9F22A528AB2EB134B73ABD40C346C94CCF52D558DB5EE164E76A'
                    || 'ED70F376F97CFF8205880B8E1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053'
                    || 'D659DC5FE265E86BEE71F477FA7D008306890C8F1295189B1EA124A72AAD30B336B93C'
                    || 'BF42C548CB4ED154D75ADD60E366E96CEF72F578FB7E0184078A0D901396199C1FA225'
                    || 'A82BAE31B437BA3DC043C649CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E'
                    || '91'),
        NULL),
    ROW(900, NULL, NULL),
    ROW(1000, X'', X'6B6579'),
    ROW(1001, X'686173686D65', X'6B6579'),
    ROW(1002, X'6B6579', X'686173686D65'),
    ROW(1003, X'006100', X'00'),
    ROW(1004,
        X'1194179A1DA023',
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB')),
    ROW(1005,
        X'1194179A1DA023A6',
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4E')),
    ROW(1006,
        X'1194179A1DA023A629',
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED1')),
    ROW(1007,
        X'1194179A1DA023A629AC2FB235B83B',
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD60'
                    || 'E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C649'
                    || 'CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B')),
    ROW(1008,
        X'1194179A1DA023A629AC2FB235B83BBE',
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD60'
                    || 'E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C649'
                    || 'CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E')),
    ROW(1009,
        X'1194179A1DA023A629AC2FB235B83BBE41',
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD60'
                    || 'E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C649'
                    || 'CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E91')),
    ROW(1010,
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD60'
                    || 'E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C649'
                    || 'CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E9114971A9D20A326A92CAF32'
                    || 'B538BB3EC144C74ACD50D356D95CDF62E568EB6EF174F77AFD800386098C0F9215981B'
                    || '9E21A427AA2DB033B639BC3FC245C84BCE51D457DA5DE063E669EC6FF275F87BFE8104'
                    || '870A8D109316991C9F22A528AB2EB134B73ABD40C346C94CCF52D558DB5EE164E76AED'
                    || '70F376F97CFF8205880B8E11'),
        from_hex('1194179A1DA023A629AC2FB235B83BBE41C447CA4DD053D659DC5FE265E86BEE71F477'
                    || 'FA7D008306890C8F1295189B1EA124A72AAD30B336B93CBF42C548CB4ED154D75ADD60'
                    || 'E366E96CEF72F578FB7E0184078A0D901396199C1FA225A82BAE31B437BA3DC043C649'
                    || 'CC4FD255D85BDE61E467EA6DF073F679FC7F0285088B0E9114971A9D20A326A92CAF32'
                    || 'B538BB3EC144C74ACD50D356D95CDF62E568EB6EF174F77AFD800386098C0F9215981B'
                    || '9E21A427AA2DB033B639BC3FC245C84BCE51D457DA5DE063E669EC6FF275F87BFE8104'
                    || '870A8D109316991C9F22A528AB2EB134B73ABD40C346C94CCF52D558DB5EE164E76AED'
                    || '70F376F97CFF8205880B8E1194179A1D')),
    ROW(1011, NULL, X''),
    ROW(1012, X'61', NULL),
    ROW(1020, X'61', X''),
    ROW(1021, X'61', X'6263');

-- query 28
WITH inputs AS (
    SELECT id, substr(payload, 2) AS byte_slice
    FROM ${case_db}.digest_inputs
    WHERE id < 1000
)
SELECT id,
       length(byte_slice) AS input_bytes,
       to_hex(sha1(byte_slice)) AS sha1_hex,
       to_hex(murmur3(byte_slice)) AS murmur3_hex,
       to_hex(spooky_hash_v2_32(byte_slice)) AS spooky32_hex,
       to_hex(spooky_hash_v2_64(byte_slice)) AS spooky64_hex,
       to_hex(xxhash64(byte_slice)) AS xxhash64_hex
FROM inputs
ORDER BY id;

-- query 29
SELECT id,
       length(payload) AS input_bytes,
       length(key_bytes) AS key_length,
       to_hex(hmac_md5(payload, key_bytes)) AS hmac_md5_hex,
       to_hex(hmac_sha1(payload, key_bytes)) AS hmac_sha1_hex,
       to_hex(hmac_sha256(payload, key_bytes)) AS hmac_sha256_hex,
       to_hex(hmac_sha512(payload, key_bytes)) AS hmac_sha512_hex
FROM ${case_db}.digest_inputs
WHERE id BETWEEN 1000 AND 1012
ORDER BY id;

-- query 30
-- The table scan keeps the guarded HMAC expressions over physical columns.
SELECT id,
       to_hex(CASE WHEN id = 1021 THEN hmac_md5(payload, key_bytes) ELSE X'FF' END) AS hmac_md5_hex,
       to_hex(CASE WHEN id = 1021 THEN hmac_sha1(payload, key_bytes) ELSE X'FF' END) AS hmac_sha1_hex,
       to_hex(CASE WHEN id = 1021 THEN hmac_sha256(payload, key_bytes) ELSE X'FF' END) AS hmac_sha256_hex,
       to_hex(CASE WHEN id = 1021 THEN hmac_sha512(payload, key_bytes) ELSE X'FF' END) AS hmac_sha512_hex
FROM ${case_db}.digest_inputs
WHERE id IN (1020, 1021)
ORDER BY id;

-- query 31
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT hmac_md5(payload, key_bytes)
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 32
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT TRY(hmac_md5(payload, key_bytes)) AS digest
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 33
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT hmac_sha1(payload, key_bytes)
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 34
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT TRY(hmac_sha1(payload, key_bytes)) AS digest
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 35
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT hmac_sha256(payload, key_bytes)
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 36
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT TRY(hmac_sha256(payload, key_bytes)) AS digest
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 37
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT hmac_sha512(payload, key_bytes)
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 38
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT TRY(hmac_sha512(payload, key_bytes)) AS digest
FROM ${case_db}.digest_inputs
WHERE id = 1020;

-- query 39
SELECT to_base32(X'61') AS base32_text,
       to_base64url(X'FBFF') AS base64url_text,
       from_base32('MF') AS base32_varchar,
       from_base32(X'4D46') AS base32_varbinary,
       from_base64url('-_9') AS base64url_varchar,
       from_base64url(X'2D5F39') AS base64url_varbinary;

-- query 40
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_base32('me');

-- query 41
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_base64url('+/8=');

-- query 42
-- Project original table columns through both overloads and the selected TRY/IF paths.
SELECT c0, to_base32(c1) AS encoded_base32, to_base64url(c1) AS encoded_base64url,
       TRY(from_base32(base32_text)) AS base32_varchar,
       TRY(from_base32(to_utf8(base32_text))) AS base32_varbinary,
       TRY(from_base64url(base64url_text)) AS base64url_varchar,
       TRY(from_base64url(to_utf8(base64url_text))) AS base64url_varbinary,
       IF(c0 = 3, X'00', from_base32(base32_text)) AS selected_base32,
       IF(c0 = 3, X'00', from_base64url(base64url_text)) AS selected_base64url
FROM ${case_db}.t0
ORDER BY c0;

-- query 43
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_utf8(X'C3A9', BIGINT '-1');

-- query 44
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT TRY(from_utf8(c1, BIGINT '-1')) AS decoded FROM ${case_db}.t0 WHERE c0 = 3;

-- query 45
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id, IF(length(key_bytes) = 0, hmac_sha256(X'61', X''), X'00') AS guarded
FROM ${case_db}.digest_inputs WHERE id = 1021;

-- query 46
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, IF(length(key_bytes) = 0, hmac_sha256(X'61', X''), X'00') AS guarded
FROM ${case_db}.digest_inputs WHERE id = 1020;

-- query 47
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id, IF(length(key_bytes) = 0, TRY(hmac_sha256(X'61', X'')), X'00') AS guarded
FROM ${case_db}.digest_inputs WHERE id IN (1020, 1021) ORDER BY id;

-- query 48
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id, IF(length(key_bytes) = 0, from_utf8(X'FF', BIGINT '-1'), 'ok') AS guarded
FROM ${case_db}.digest_inputs WHERE id = 1021;

-- query 49
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, IF(length(key_bytes) = 0, from_utf8(X'FF', BIGINT '-1'), 'ok') AS guarded
FROM ${case_db}.digest_inputs WHERE id = 1020;

-- query 50
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id, IF(length(key_bytes) = 0, TRY(from_utf8(X'FF', BIGINT '-1')), 'ok') AS guarded
FROM ${case_db}.digest_inputs WHERE id IN (1020, 1021) ORDER BY id;

-- query 51
-- A negative code point is narrowed to 32 bits. -4294967231 becomes 65.
SELECT from_utf8(X'', BIGINT '-1') AS empty_input,
       from_utf8(X'41', BIGINT '-4293853184') AS ascii_input,
       from_utf8(X'42FF', BIGINT '-4294967231') AS narrowed,
       from_utf8(X'C3A9', BIGINT '-4294967231') AS valid_input,
       TRY(from_utf8(X'FF', BIGINT '1114112')) AS caught;

-- query 52
-- The upper bound applies before the code point is narrowed to 32 bits.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_utf8(X'41', BIGINT '4294967361');

-- query 53
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_utf8(X'41', BIGINT '4294967295');

-- query 54
-- The narrowed code point is the surrogate 55296.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_utf8(X'41', BIGINT '-4294912000');

-- query 55
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- The narrowed code point is 1114112.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_utf8(X'FF', BIGINT '-4293853184');
