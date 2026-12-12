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

-- Verify the count from a three-way self-join under the default session settings.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t1 (
    k1 INT
) WITH (format_version = 3);

INSERT INTO ${case_db}.t1 SELECT generate_series FROM TABLE(sequence(1, 65535)) AS generate_series(generate_series);
INSERT INTO ${case_db}.t1 SELECT k1 + 65535 FROM ${case_db}.t1;
INSERT INTO ${case_db}.t1 SELECT k1 + 65535 * 2 FROM ${case_db}.t1;
INSERT INTO ${case_db}.t1 SELECT k1 + 65535 * 3 FROM ${case_db}.t1;

-- query 2
-- Each key contributes its multiplicity cubed. Of the seven 65535-key ranges,
-- six occur once and one occurs twice, giving 65535 * (6 + 8) = 917490 matches.
with tw1 as (
    select k1 from ${case_db}.t1 join  ${case_db}.t1 t2 using(k1)
)
select
    count(1) from tw1 join  ${case_db}.t1 t3 using(k1);
