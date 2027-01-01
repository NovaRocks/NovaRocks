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
-- @order_sensitive=true
SELECT id, old_name FROM paimon.fixture.append_rename
FOR VERSION AS OF 'before_rename' ORDER BY id;

-- query 2
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT c.id, c.name, h.old_name
FROM paimon.fixture.append_rename AS c
JOIN paimon.fixture.append_rename FOR VERSION AS OF 'before_rename' AS h ON c.id = h.id
ORDER BY c.id;

-- query 3
-- @skip_trino=The reference cluster has no Paimon catalog.
WITH "append_rename$files" AS (SELECT 7 AS id)
SELECT id FROM "append_rename$files";
