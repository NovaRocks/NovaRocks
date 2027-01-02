#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.


"""Produce the files and read the exact stored columns independently of HMS."""

import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def iceberg(spark, path, rows, create):
    jvm = spark._jvm
    api = jvm.org.apache.iceberg
    tables = api.hadoop.HadoopTables(spark.sparkContext._jsc.hadoopConfiguration())
    if create:
        fields = api.types.Types
        bigint = fields.LongType.get()
        schema = api.Schema([fields.NestedField.optional(1, "user_id", bigint),
                             fields.NestedField.optional(2, "amount", bigint)])
        tables.create(schema, api.PartitionSpec.unpartitioned(), {"format-version": "2"}, path)
        data = spark.createDataFrame(rows, "user_id long, amount long")
        data.write.format("iceberg").mode("append").save(path)
    table = tables.load(path)
    metadata = table.operations().current()
    pointer = metadata.metadataFileLocation()
    # Read the pointed-to version, not a cached Spark catalog entry.
    loaded = api.TableMetadataParser.read(table.io(), pointer)
    if (loaded.formatVersion() != 2 or loaded.location() != path
            or loaded.uuid() != metadata.uuid()
            or loaded.currentSnapshot().snapshotId() != table.currentSnapshot().snapshotId()):
        raise ValueError(f"Iceberg identity mismatch at {path}")
    return {"metadata_location": pointer, "table_uuid": loaded.uuid(),
            "snapshot_id": loaded.currentSnapshot().snapshotId(), "location": loaded.location()}


def materialize(spark, catalog, create):
    result = {}
    for name, obj in catalog["files"].items():
        path, fmt, rows = obj["location"], obj["format"], obj["rows"]
        if fmt == "iceberg":
            result[name] = iceberg(spark, path, rows, create)
        elif name == "nested_orders":
            if create:
                schema = "seq int, customer struct<id:int>, tags array<int>, scores map<string,int>"
                spark.createDataFrame(rows, schema).write.mode("errorifexists").parquet(path)
            data = spark.read.parquet(path)
            types = [["seq", "int"], ["customer", "struct<id:int>"],
                     ["tags", "array<int>"], ["scores", "map<string,int>"]]
            actual = [[r.seq, None if r.customer is None else list(r.customer), r.tags, r.scores]
                      for r in data.orderBy("seq").collect()]
            if [list(pair) for pair in data.dtypes] != types or actual != rows:
                raise ValueError(f"Nested file readback differs at {path}: {data.dtypes}, {actual}")
            result[name] = {"columns": types, "rows": actual}
            continue
        elif name == "scalar_orders":
            # Keep the civil timestamp as text across the Python/JVM boundary.
            # Spark writes microsecond precision into the original INT96.
            spark.conf.set("spark.sql.session.timeZone", "UTC")
            spark.conf.set("spark.sql.parquet.outputTimestampType", "INT96")
            if create:
                batch = spark.createDataFrame(rows, "units int, amount int, label string, stamp string")
                batch.selectExpr("units", "amount", "label", "CAST(stamp AS TIMESTAMP) AS event_at") \
                    .write.mode("errorifexists").parquet(path)
            data = spark.read.parquet(path)
            types = [["units", "int"], ["amount", "int"], ["label", "string"], ["event_at", "timestamp"]]
            actual = data.selectExpr("units", "amount", "label",
                                     "date_format(event_at, 'yyyy-MM-dd HH:mm:ss.SSSSSS')").collect()
            records = sorted((list(row) for row in actual), key=repr)
            if [list(pair) for pair in data.dtypes] != types or records != sorted(rows, key=repr):
                raise ValueError(f"Scalar file readback differs at {path}: {data.dtypes}, {records}")
            result[name] = {"columns": types, "rows": records}
            continue
        elif create:
            schema = "amount long, note string" if name == "flat_orders" else "user_id long, amount long"
            spark.createDataFrame(rows, schema).write.format(fmt).mode("errorifexists").save(path)
        # A direct path read must not synthesize a partition column.
        data = spark.read.format(fmt).load(path)
        types = [["amount", "bigint"], ["note", "string"]] if name == "flat_orders" else [
            ["user_id", "bigint"], ["amount", "bigint"]]
        actual = [list(row) for row in data.collect()]
        if [list(pair) for pair in data.dtypes] != types or sorted(actual, key=repr) != sorted(rows, key=repr):
            raise ValueError(f"File readback differs at {path}: {data.dtypes}, {actual}")
        result.setdefault(name, {}).update(columns=types, rows=sorted(actual, key=repr))
    return result


if __name__ == "__main__":
    definition = json.loads(Path(sys.argv[1]).read_text())
    spark = SparkSession.builder.appName("hive-reference-files").getOrCreate()
    try:
        facts = {alias: materialize(spark, side, sys.argv[2] == "create")
                 for alias, side in definition["catalogs"].items()}
        print("HIVE_FACTS=" + json.dumps(facts, sort_keys=True))
    finally:
        spark.stop()
