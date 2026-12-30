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

-- @sequential=true

-- query 1
-- @result_contains=TRC10_FIXTURE_READY
shell: "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/prepare.sh" normal ${case_db} trc10_${uuid0}

-- query 2
-- @result_contains=TRC10_TRINO_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/reference.py" normal ${case_db} trc10_${uuid0}

-- query 3
-- @result_contains=TRC10_NOVA_EVENTS_OK
SELECT IF(count(*) = 4 AND
          count_if(id = 7 AND business = 'paid' AND kind = 'insert' AND commit_id = 96
                   AND ord = 0 AND at = s.committed_at) = 2 AND
          count_if(id = 7 AND business = 'paid' AND kind = 'delete' AND commit_id = 104
                   AND ord = 1 AND at = s.committed_at) = 2 AND
          min(typeof(at)) = 'timestamp(3) with time zone' AND min(typeof(ord)) = 'integer',
          'TRC10_NOVA_EVENTS_OK', 'unexpected event rows')
FROM TABLE(ice_rest.system.table_changes(
    end_snapshot_id => BIGINT '104', schema_name => '${case_db}',
    start_snapshot_id => BIGINT '101', table_name => 'trc10_${uuid0}'
)) AS e(id, business, kind, commit_id, at, ord)
JOIN ice_rest.${case_db}."trc10_${uuid0}$snapshots" s ON e.commit_id = s.snapshot_id;

-- query 4
-- @result_contains=TRC10_NOVA_REPLACE_EMPTY
SELECT IF(count(*) = 0, 'TRC10_NOVA_REPLACE_EMPTY', 'replace produced rows')
FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '96', BIGINT '103'));

-- query 5
-- @skip_result_check=true
USE ice_rest.${case_db};
CREATE MATERIALIZED VIEW trc10_mv_${uuid0} AS SELECT count(*) AS total FROM trc10_${uuid0};
REFRESH MATERIALIZED VIEW trc10_mv_${uuid0};

-- query 6
-- @result_contains=rewritten with mv: trc10_mv_${uuid0}
-- @result_contains=relation-kind=table-function
-- @result_contains=PHYSICAL PLAN version=
-- @result_not_contains=contract-revision=
-- @result_not_contains=, revision=
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT 'current' AS source_kind, count(*) AS rows_seen FROM trc10_${uuid0}
UNION ALL
SELECT 'events', count(*) FROM TABLE(system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '101', BIGINT '104'));

-- query 7
-- @result_contains=TRC10_SNAPSHOT_AND_EVENT_COUNTS_OK
SELECT IF(count_if(source_kind = 'current' AND rows_seen = 0) = 1
       AND count_if(source_kind = 'events' AND rows_seen = 4) = 1,
       'TRC10_SNAPSHOT_AND_EVENT_COUNTS_OK', 'unexpected branch counts')
FROM (
    SELECT 'current' AS source_kind, count(*) AS rows_seen FROM trc10_${uuid0}
    UNION ALL
    SELECT 'events', count(*) FROM TABLE(system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '101', BIGINT '104'))
) counts;

-- query 8
-- @skip_result_check=true
-- @expect_update_count=4
CREATE TABLE event_bag_${uuid0} AS
SELECT * FROM TABLE(system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '101', BIGINT '104'))
AS e(id, business, kind, commit_id, event_time, ord);

-- query 9
-- @skip_result_check=true
-- @expect_update_count=4
INSERT INTO event_bag_${uuid0}
SELECT * FROM TABLE(system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '101', BIGINT '104'));

-- query 10
-- @result_contains=ICE_LOAD_OK
SELECT IF(count(*)=8 AND count_if(kind='insert' AND ord=0)=4 AND count_if(kind='delete' AND ord=1)=4
  AND min(typeof(event_time))='timestamp(6) with time zone', 'ICE_LOAD_OK','unexpected load')
FROM event_bag_${uuid0} e JOIN "trc10_${uuid0}$snapshots" s
ON e.commit_id=s.snapshot_id AND e.event_time=s.committed_at;

-- query 11
-- @skip_result_check=true
CREATE TABLE event_counts_${uuid0} (id BIGINT, n BIGINT) WITH (format_version=3);

-- query 12
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO event_counts_${uuid0} t USING (
  SELECT order_id, count(*) n FROM TABLE(system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '101', BIGINT '104'))
  AS events(order_id, business, kind, commit_id, event_time, ord)
  WHERE kind='insert' GROUP BY order_id
) s ON s.order_id=t.id WHEN NOT MATCHED THEN INSERT (id,n) VALUES (s.order_id,s.n);

-- query 13
-- @result_contains=ICE_MERGE_OK
SELECT IF(count(*)=1 AND min(id)=7 AND min(n)=2, 'ICE_MERGE_OK','unexpected merge')
FROM event_counts_${uuid0};

-- query 14
-- @skip_result_check=true
DROP MATERIALIZED VIEW trc10_mv_${uuid0};

-- query 15
-- @result_contains=TRC10_FIXTURE_READY
shell: "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/prepare.sh" history ${case_db} trc10_${uuid0}

-- query 16
-- @result_contains=TRC10_TRINO_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/reference.py" history ${case_db} trc10_${uuid0}

-- query 17
-- @result_contains=TRC10_NOVA_HISTORICAL_OK
SELECT IF(count(*) = 2 AND
          count_if(order_key = 17 AND _change_type IS NULL
                   AND event_kind = 'insert' AND _change_version_id = 160) = 1 AND
          count_if(order_key = 17 AND _change_type IS NULL
                   AND event_kind = 'delete' AND _change_version_id = 169) = 1,
          'TRC10_NOVA_HISTORICAL_OK', 'unexpected historical rows')
FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '104', BIGINT '170'))
AS e(order_key, _change_type, event_kind, _change_version_id, event_time, ord);

-- query 18
-- @result_contains=TRC10_NOVA_OLD_END_NAME_OK
SELECT IF(count_if(order_id = 7) = 4, 'TRC10_NOVA_OLD_END_NAME_OK', 'unexpected end schema')
FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '101', BIGINT '104'));

-- query 19
-- @result_contains=TRC10_FIXTURE_READY
shell: "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/prepare.sh" rejected ${case_db} trc10_${uuid0}

-- query 20
-- @result_contains=TRC10_TRINO_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/reference.py" rejected ${case_db} trc10_${uuid0}

-- query 21
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT _change_ordinal FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '170', BIGINT '182')) LIMIT 1;

-- query 22
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT _change_ordinal FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '170', BIGINT '170'));

-- query 23
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT _change_ordinal FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '182', BIGINT '170'));

-- query 24
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT _change_ordinal FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '0', BIGINT '182'));

-- query 25
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT _change_ordinal FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '190', BIGINT '182'));

-- query 26
-- @result_contains=TRC10_FIXTURE_READY
shell: "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/prepare.sh" expire ${case_db} trc10_${uuid0}

-- query 27
-- @result_contains=TRC10_TRINO_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/reference.py" expire ${case_db} trc10_${uuid0}

-- query 28
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT _change_ordinal FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_${uuid0}', BIGINT '190', BIGINT '182'));

-- query 29
-- @skip_result_check=true
DROP TABLE ice_rest.${case_db}.trc10_${uuid0};

-- query 30
-- @result_contains=TRC10_FIXTURE_READY
shell: "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-table-changes/prepare.sh" ranges ${case_db} trc10_ranges_${uuid0}

-- query 31
-- @result_contains=TRC10_NOVA_RANGES_OK
-- @statement_detail=scope=all,node=scan,relation=ice_rest.system.table_changes,metric=readerOpens,sum>=2
-- @statement_detail=scope=all,node=scan,relation=ice_rest.system.table_changes,metric=readerCloses,sum>=2
SELECT IF(count(*) = 8192 AND count(DISTINCT id) = 8192 AND min(id) = 0 AND max(id) = 8191
          AND count_if(business = 'paid' AND kind = 'insert' AND commit_id = 202 AND ord = 0) = 8192,
          'TRC10_NOVA_RANGES_OK', 'unexpected rows from Parquet ranges')
FROM TABLE(ice_rest.system.table_changes('${case_db}', 'trc10_ranges_${uuid0}', BIGINT '201', BIGINT '202'))
AS e(id, business, kind, commit_id, at, ord);

-- query 32
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.trc10_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest.${case_db}.trc10_ranges_${uuid0};
DROP TABLE IF EXISTS ice_rest.${case_db}.event_counts_${uuid0};
DROP TABLE IF EXISTS ice_rest.${case_db}.event_bag_${uuid0};
