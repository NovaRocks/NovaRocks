// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

try {
  import org.apache.iceberg.spark.Spark3Util
  import org.apache.spark.sql.types.{ArrayType, DataType, DoubleType, IntegerType, LongType}

  case class HashTarget(variant: String, testCase: String, table: String, uuid: String, snapshot: Long)
  val targets = Seq(
    __STATE_TARGETS__
  )
  require(Spark3Util.loadIcebergTable(spark, "ice_rest_mv.ns.hash_source").uuid().toString == "__INPUT_UUID__",
    "the independent reader opened a different source object")
  val source = spark.read.format("iceberg").option("snapshot-id", "__INPUT_SNAPSHOT__")
    .load("ice_rest_mv.ns.hash_source").select("k", "d").collect()
  def bits(value: Double): Long = java.lang.Double.doubleToRawLongBits(value)
  val zerosFor21 = source.filter(row => !row.isNullAt(0) && row.getLong(0) == 21L && row.getDouble(1) == 0.0)
    .map(row => bits(row.getDouble(1))).toSet
  require(source.length == 7 && zerosFor21 == Set(0L, Long.MinValue) &&
    source.count(row => !row.isNullAt(1) && java.lang.Double.isNaN(row.getDouble(1))) == 2,
    "the pinned source did not contain the intended signed-zero and NaN values")
  require(Spark3Util.loadIcebergTable(spark, "ice_rest_mv.ns.hash_empty_source").currentSnapshot() == null,
    "the global group must come from a never-published input")

  // Frozen independently from the V1 definition. The external reader uses the
  // stored BIGINT bits verbatim and never calls the native hash implementation.
  val expected = Map(
    "int" -> Map(
      "null" -> (1L, "06312a7ba27624ce"), "-7" -> (1L, "ef676f94763eb4ad"),
      "21" -> (4L, "8f3f44dd7cf7907e"), "22" -> (1L, "311c6362163d1505")),
    "pair" -> Map(
      "zero/null" -> (1L, "b339383e16db1760"), "zero/21" -> (2L, "1b560df406fc5ef0"),
      "zero/22" -> (1L, "5a0970ad2c5dd827"), "NaN/21" -> (2L, "2e6f324bd1b67293"),
      "null/-7" -> (1L, "e9c076d1c970039c")),
    "list" -> Map(
      "null" -> (1L, "06312a7ba27624ce"), "[]" -> (1L, "684a22b2e2e86f6e"),
      "[1,null]" -> (1L, "98d1d2bc2f5c9350"), "[1,2]" -> (3L, "cdfdbc7990d54595"),
      "[2,1]" -> (1L, "2bdb3d5a5758a25f")),
    "global" -> Map("()" -> (0L, "cbf29ce484222325"))
  )
  val verified = targets.map { target =>
    val qualified = s"ice_rest_mv.ns.${target.table}"
    val table = Spark3Util.loadIcebergTable(spark, qualified)
    require(table.uuid().toString == target.uuid && table.currentSnapshot().snapshotId() == target.snapshot,
      s"the independent reader opened a different physical T for $target")
    val data = spark.read.format("iceberg").option("snapshot-id", target.snapshot.toString).load(qualified)
    val keys = target.testCase match {
      case "int" => Seq(LongType)
      case "pair" => Seq(DoubleType, LongType)
      case "list" => Seq(ArrayType(IntegerType, containsNull = true))
      case "global" => Seq.empty[DataType]
    }
    val keyNames = keys.indices.map(index => s"_mv_key_$index")
    require(data.schema("_mv_group_hash").dataType == LongType &&
      data.schema("_mv_group_count").dataType == LongType &&
      data.schema("_mv_relation_id").dataType == IntegerType &&
      data.schema.fields.map(_.name).filter(_.startsWith("_mv_key_")).toList == keyNames.toList &&
      keys.zip(keyNames).forall { case (ty, column) => data.schema(column).dataType == ty },
      s"the physical T schema reordered or changed a typed key for $target")
    val rows = data.select("_mv_relation_id", (Seq("_mv_group_hash", "_mv_group_count", "_file") ++ keyNames): _*).collect()
    val bag = rows.map { row =>
      def bigint(index: Int): String = if (row.isNullAt(index)) "null" else row.getLong(index).toString
      def double(index: Int): String = {
        if (row.isNullAt(index)) "null"
        else if (java.lang.Double.isNaN(row.getDouble(index))) "NaN"
        else { require(row.getDouble(index) == 0.0); "zero" }
      }
      require(row.getInt(0) == 0 && row.getString(3).nonEmpty, s"unproved state row origin for $target")
      val key = target.testCase match {
        case "int" => bigint(4)
        case "pair" => double(4) + "/" + bigint(5)
        case "list" if row.isNullAt(4) => "null"
        case "list" => row.getSeq[Any](4).map(value => Option(value).fold("null")(_.toString)).mkString("[", ",", "]")
        case "global" => "()"
      }
      key -> (row.getLong(2), f"${row.getLong(1)}%016x")
    }
    require(bag.length == bag.toMap.size && bag.toMap == expected(target.testCase),
      s"persisted group hash or row bag mismatch for $target: ${bag.toList}")
    val ordered = bag.toList.sortBy(_._1)
    println(s"MV_PERSISTED_HASH_VERIFIED ${target.variant}/${target.testCase} table=${target.table} uuid=${target.uuid} snapshot=${target.snapshot} rows=$ordered")
    (target.variant, target.testCase, ordered)
  }
  val byVariant = verified.groupBy(_._1).map { case (variant, rows) =>
    variant -> rows.map { case (_, testCase, bag) => testCase -> bag }.toMap
  }
  require(byVariant.size == 2 && byVariant("primary") == byVariant("peer"), "native process sets did not reproduce the same complete bags")
} catch { case error: Throwable => error.printStackTrace(); System.exit(1) }
