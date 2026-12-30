// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

VariantFixture.observe()

// Verify the live values through Iceberg's reader after NovaRocks rewrites.
val observed = VariantFixture.load()
val rows = IcebergGenerics.read(observed).build()
try {
  if (observed.schema().findField("k") != null) {
    val original = java.util.UUID.fromString("f24f9b64-81fa-49d1-b74e-8c09a6e31c56")
    val inserted = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    val keys = rows.asScala.map { row =>
      (row.getField("id").asInstanceOf[Integer].intValue(), Option(row.getField("k").asInstanceOf[java.util.UUID]))
    }.toVector.sortBy(_._1)
    require(keys == Vector((2,None),(3,Some(original)),(4,Some(inserted)),(99,Some(original))))
    println("IRU9_UUID_READBACK_OK")
  } else if (observed.schema().findField("st.v") != null) {
    val values = rows.asScala.map { row =>
      val n = Option(row.getField("st").asInstanceOf[Record]).map { st =>
        val value = st.getField("v").asInstanceOf[Variant].value()
        require(value.`type`() == org.apache.iceberg.variants.PhysicalType.INT32)
        value.asPrimitive().get().asInstanceOf[Integer].intValue()
      }
      (row.getField("id").asInstanceOf[Integer].intValue(), n)
    }.toVector.sortBy(_._1)
    require(values == Vector((2,None),(11,Some(42))))
    println("IRU9_NESTED_READBACK_OK")
  }
} finally rows.close()
