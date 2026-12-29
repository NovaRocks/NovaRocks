// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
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

use super::*;
use crate::iceberg::{
    arrow::schema_to_arrow_schema,
    io::FileIO,
    spec::{Datum, NestedField, Schema as IcebergSchema, StructType},
};
use arrow::array::{ArrayRef, FixedSizeBinaryArray, StructArray};
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::LogicalType};

#[tokio::test]
async fn writes_uuid_annotation_only_for_the_bound_id() {
    let uuid_type = Type::Primitive(PrimitiveType::Uuid);
    let schema = Arc::new(
        IcebergSchema::builder()
            .with_fields([
                NestedField::optional(7, "k", uuid_type.clone()).into(),
                NestedField::optional(9, "fixed", Type::Primitive(PrimitiveType::Fixed(16))).into(),
                NestedField::optional(
                    10,
                    "nested",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(11, "k", uuid_type).into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .unwrap(),
    );
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let first = uuid::Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap();
    let last = uuid::Uuid::parse_str("ff112233-4455-6677-8899-aabbccddeeff").unwrap();
    let values: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_iter([last.as_bytes(), first.as_bytes()].into_iter())
            .unwrap(),
    );
    let DataType::Struct(fields) = arrow.field(2).data_type() else {
        panic!("expected struct")
    };
    let nested = StructArray::new(fields.clone(), vec![values.clone()], None);
    let batch = RecordBatch::try_new(
        arrow.clone(),
        vec![values.clone(), values, Arc::new(nested)],
    )
    .unwrap();
    let io = FileIO::new_with_memory();
    let path = "memory:///logical.parquet";
    let mut writer = DataParquetBuilder::new(WriterProperties::default(), schema, &arrow)
        .unwrap()
        .build(io.new_output(path).unwrap())
        .await
        .unwrap();
    writer.write(&batch).await.unwrap();
    let report = writer
        .close()
        .await
        .unwrap()
        .pop()
        .unwrap()
        .build()
        .unwrap();
    let bytes = io.new_input(path).unwrap().read().await.unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let columns = reader.parquet_schema().columns();
    assert_eq!(columns.len(), 3);
    for (column, id) in columns.iter().zip([7, 9, 11]) {
        assert_eq!(column.self_type().get_basic_info().id(), id);
        assert_eq!(column.type_length(), 16);
        if id == 9 {
            assert_eq!(column.logical_type_ref(), None);
        } else {
            assert_eq!(column.logical_type_ref(), Some(&LogicalType::Uuid));
            assert_eq!(report.lower_bounds().get(&id), Some(&Datum::uuid(first)));
            assert_eq!(report.upper_bounds().get(&id), Some(&Datum::uuid(last)));
        }
    }
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    let k = batch
        .column(0)
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(k.value(0), last.as_bytes());
    assert_eq!(k.value(1), first.as_bytes());
}

#[tokio::test]
async fn variant_keeps_the_outer_id_and_never_indexes_the_encoding_fields() {
    use arrow::array::{Array, BinaryArray, LargeBinaryArray};
    let schema = Arc::new(
        IcebergSchema::builder()
            .with_fields([NestedField::optional(
                19,
                "v",
                Type::Variant(crate::iceberg::spec::VariantType),
            )
            .into()])
            .build()
            .unwrap(),
    );
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    // Empty dictionary followed by a signed INT8 payload, a Variant null and SQL NULL.
    let input = LargeBinaryArray::from(vec![
        Some(&[5u8, 0, 0, 0, 1, 0, 0, 12, 42][..]),
        Some(&[4, 0, 0, 0, 1, 0, 0, 0][..]),
        None,
    ]);
    let batch = RecordBatch::try_from_iter([("v", Arc::new(input) as ArrayRef)]).unwrap();
    let batch = crate::commit::write_adaptation::adapt_batch(&batch, &arrow).unwrap();
    let io = FileIO::new_with_memory();
    let path = "memory:///variant.parquet";
    let mut writer = DataParquetBuilder::new(WriterProperties::default(), schema, &arrow)
        .unwrap()
        .build(io.new_output(path).unwrap())
        .await
        .unwrap();
    writer.write(&batch).await.unwrap();
    let report = writer
        .close()
        .await
        .unwrap()
        .pop()
        .unwrap()
        .build()
        .unwrap();
    assert_eq!(report.record_count(), 3);
    assert!(report.lower_bounds().is_empty());
    assert!(report.upper_bounds().is_empty());
    assert!(report.value_counts().is_empty());
    let bytes = io.new_input(path).unwrap().read().await.unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let group = &reader.parquet_schema().root_schema().get_fields()[0];
    assert_eq!(group.get_basic_info().id(), 19);
    assert_eq!(
        group.get_basic_info().logical_type_ref(),
        Some(&LogicalType::variant(Some(1)))
    );
    assert_eq!(group.get_fields().len(), 2);
    for (field, name) in group.get_fields().iter().zip(["metadata", "value"]) {
        assert_eq!(field.name(), name);
        assert!(!field.get_basic_info().has_id());
    }
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    let array = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert!(array.is_null(2));
    assert!(!array.is_null(1));
    let values = array
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(values.value(0), &[12, 42]);
    assert_eq!(values.value(1), &[0]);
}
