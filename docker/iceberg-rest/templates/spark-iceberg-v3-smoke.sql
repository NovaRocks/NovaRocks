-- novarocks-generated-shared-spark-v3-smoke-v1
CREATE NAMESPACE ice_rest.__NOVA_SMOKE_NAMESPACE__;

CREATE TABLE ice_rest.__NOVA_SMOKE_NAMESPACE__.spark_v3_smoke (
  id BIGINT,
  data STRING,
  category STRING,
  ts TIMESTAMP
) USING iceberg
TBLPROPERTIES (
  'format-version' = '3',
  'write.row-lineage' = 'true',
  'write.format.default' = 'parquet'
);

INSERT INTO ice_rest.__NOVA_SMOKE_NAMESPACE__.spark_v3_smoke VALUES
  (1, 'spark-v3-a', 'alpha', TIMESTAMP '2026-05-07 00:00:00'),
  (2, 'spark-v3-b', 'beta', TIMESTAMP '2026-05-07 00:01:00'),
  (3, 'spark-v3-c', 'alpha', TIMESTAMP '2026-05-07 00:02:00');

SELECT * FROM ice_rest.__NOVA_SMOKE_NAMESPACE__.spark_v3_smoke ORDER BY id;
