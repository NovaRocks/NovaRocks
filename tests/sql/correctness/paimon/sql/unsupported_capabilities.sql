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

-- query 1
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @expect_error=no distributed write capability
INSERT INTO paimon.fixture.pk_default
VALUES (9, 9, 'forbidden');

-- query 2
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @expect_error=no catalog mutation capability
CREATE TABLE paimon.fixture.forbidden (id INT);

-- query 3
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @expect_error=no metadata maintenance capability
ALTER TABLE paimon.fixture.pk_default EXECUTE optimize;

-- query 4
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @expect_error=no statistics capability
ANALYZE paimon.fixture.pk_default;

-- query 5
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @expect_error=Paimon requires a supported ordinary current table
SELECT * FROM paimon.fixture.unsupported_nested;

-- query 6
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @expect_error=Paimon requires a supported ordinary current table
SELECT * FROM paimon.fixture.unsupported_timestamp_ltz;
