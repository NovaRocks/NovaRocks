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

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Date32Array, ListArray, MapArray, RecordBatch, StructArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema};
use novarocks_connector_types::ConnectorErrorKind;
use novarocks_iceberg::iceberg::spec::{
    FormatVersion, ListType, MapType, NestedField, PrimitiveType, Schema, StructType, Type,
};
use novarocks_iceberg::typed_read::{
    IcebergColumnHandle, IcebergSchemaBindingRequest, IcebergSplitFacts, bind_scan_columns,
};
use parquet::arrow::{
    ArrowWriter, PARQUET_FIELD_ID_META_KEY, arrow_reader::ParquetRecordBatchReaderBuilder,
};

fn field(id: i32, name: &str, ty: DataType, nullable: bool) -> Field {
    Field::new(name, ty, nullable)
        .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())])
}

fn read(
    target: Type,
    version: Option<FormatVersion>,
    array: ArrayRef,
) -> Result<ArrayRef, novarocks_connector_types::ConnectorError> {
    let table = Schema::builder()
        .with_fields([Arc::new(NestedField::optional(1, "d", target))])
        .build()
        .unwrap();
    let schema = Arc::new(ArrowSchema::new(vec![field(
        1,
        "d",
        array.data_type().clone(),
        true,
    )]));
    let columns = [IcebergColumnHandle::base_column_of(&table, 1)?];
    let binding = bind_scan_columns(IcebergSchemaBindingRequest {
        table_version: version,
        table_schema: &table,
        file_schema: &schema,
        name_mapping: None,
        partition_spec: None,
        partition_values: None,
        columns: &columns,
    })?;
    let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
    let facts = IcebergSplitFacts {
        partition_path: None,
        modified_micros: None,
        path: "dates.parquet",
        file_first_row_id: None,
        data_sequence_number: None,
    };
    Ok(binding.materialize(&batch, None, &facts)?.remove(0))
}

#[test]
fn parquet_dates_require_v3_and_an_unzoned_target() {
    let schema = Arc::new(ArrowSchema::new(vec![field(
        1,
        "d",
        DataType::Date32,
        true,
    )]));
    let file = tempfile::tempfile().unwrap();
    let mut writer = ArrowWriter::try_new(file.try_clone().unwrap(), schema.clone(), None).unwrap();
    // 2000-02-29 and the day before the epoch.
    writer
        .write(
            &RecordBatch::try_new(
                schema,
                vec![Arc::new(Date32Array::from(vec![
                    Some(11016),
                    None,
                    Some(-1),
                ]))],
            )
            .unwrap(),
        )
        .unwrap();
    writer.close().unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let input = batch.column(0);
    for version in [Some(FormatVersion::V1), Some(FormatVersion::V2), None] {
        let failure = read(PrimitiveType::Timestamp.into(), version, input.clone()).unwrap_err();
        assert_eq!(
            failure.kind(),
            if version.is_some() {
                ConnectorErrorKind::CorruptData
            } else {
                ConnectorErrorKind::Unsupported
            }
        );
    }
    let v3 = Some(FormatVersion::V3);
    for ty in [PrimitiveType::Timestamptz, PrimitiveType::TimestamptzNs] {
        assert!(read(ty.into(), v3, input.clone()).is_err());
    }
    let us = read(PrimitiveType::Timestamp.into(), v3, input.clone()).unwrap();
    let ns = read(PrimitiveType::TimestampNs.into(), v3, input.clone()).unwrap();
    assert_eq!(
        us.as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(951782400000000), None, Some(-86400000000)]
    );
    assert_eq!(
        ns.as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(951782400000000000), None, Some(-86400000000000)]
    );
}

#[test]
fn only_reachable_dates_must_fit_the_target_unit() {
    let v3 = Some(FormatVersion::V3);
    let dates = Arc::new(Date32Array::from(vec![120530, 1, 120530])) as ArrayRef;
    let child = Arc::new(field(2, "child", DataType::Date32, true));
    let target = Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
        2,
        "child",
        PrimitiveType::TimestampNs.into(),
    ))]));
    for visible in [false, true] {
        let array = StructArray::new(
            Fields::from(vec![child.clone()]),
            vec![dates.clone()],
            Some(NullBuffer::from(vec![visible, true, false])),
        );
        assert_eq!(read(target.clone(), v3, Arc::new(array)).is_err(), visible);
    }
    let offsets = OffsetBuffer::new(vec![0, 1, 2, 3].into());
    let list = ListArray::new(child, offsets.clone(), dates.clone(), None);
    let target = Type::List(ListType::new(Arc::new(NestedField::list_element(
        2,
        PrimitiveType::TimestampNs.into(),
        false,
    ))));
    assert!(read(target.clone(), v3, Arc::new(list.clone())).is_err());
    let slice = read(target, v3, Arc::new(list.slice(1, 1))).unwrap();
    let slice = slice.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(slice.value_offsets(), [1, 2]);
    assert_eq!(
        slice
            .value(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap()
            .value(0),
        86_400_000_000_000
    );
    let entries = StructArray::new(
        Fields::from(vec![
            field(2, "key", DataType::Date32, false),
            field(3, "value", DataType::Date32, true),
        ]),
        vec![
            Arc::new(Date32Array::from(vec![120530, 1, 2])),
            Arc::new(Date32Array::from(vec![3, -1, 120530])),
        ],
        None,
    );
    let map = MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        offsets,
        entries,
        None,
        false,
    );
    let target = Type::Map(MapType::new(
        Arc::new(NestedField::map_key_element(
            2,
            PrimitiveType::TimestampNs.into(),
        )),
        Arc::new(NestedField::map_value_element(
            3,
            PrimitiveType::TimestampNs.into(),
            false,
        )),
    ));
    for index in [0, 2] {
        assert!(read(target.clone(), v3, Arc::new(map.slice(index, 1))).is_err());
    }
    let slice = read(target, v3, Arc::new(map.slice(1, 1))).unwrap();
    let slice = slice.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(slice.value_offsets(), [1, 2]);
    for (column, sign) in [(slice.keys(), 1), (slice.values(), -1)] {
        assert_eq!(
            column
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap()
                .value(1),
            sign * 86_400_000_000_000
        );
    }
}

#[test]
fn unchanged_structs_and_unmodified_siblings_reuse_their_arrays() {
    let v3 = Some(FormatVersion::V3);
    let first = Arc::new(Date32Array::from(vec![Some(1), None])) as ArrayRef;
    let second = Arc::new(Date32Array::from(vec![Some(2), Some(3)])) as ArrayRef;
    let physical = Arc::new(StructArray::new(
        Fields::from(vec![
            field(2, "a", DataType::Date32, true),
            field(3, "b", DataType::Date32, true),
        ]),
        vec![first.clone(), second.clone()],
        None,
    )) as ArrayRef;
    let date = |id, name| Arc::new(NestedField::optional(id, name, PrimitiveType::Date.into()));
    let same = Type::Struct(StructType::new(vec![date(2, "a"), date(3, "b")]));
    let unchanged = read(same, v3, physical.clone()).unwrap();
    assert!(Arc::ptr_eq(&physical, &unchanged));

    let reordered = Type::Struct(StructType::new(vec![date(3, "b"), date(2, "renamed")]));
    let output = read(reordered, v3, physical).unwrap();
    let output = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(output.fields()[1].name(), "renamed");
    assert!(Arc::ptr_eq(&second, output.column(0)));
    assert!(Arc::ptr_eq(&first, output.column(1)));
}

#[test]
fn rebuilding_a_zero_member_struct_keeps_its_length_and_validity() {
    let v3 = Some(FormatVersion::V3);
    let validity = NullBuffer::from(vec![true, false]);
    let input = StructArray::new(
        Fields::from(vec![field(2, "removed", DataType::Date32, true)]),
        vec![Arc::new(Date32Array::from(vec![1, 2]))],
        Some(validity.clone()),
    );
    let target = Type::Struct(StructType::new(vec![]));
    let empty = read(target, v3, Arc::new(input)).unwrap();
    assert_eq!(empty.len(), 2);
    assert_eq!(empty.nulls(), Some(&validity));
    assert_eq!(empty.data_type(), &DataType::Struct(Fields::empty()));

    let target = Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
        3,
        "new",
        PrimitiveType::Date.into(),
    ))]));
    let added = read(target, v3, empty).unwrap();
    let added = added.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(added.nulls(), Some(&validity));
    assert_eq!(added.column(0).len(), 2);
    assert_eq!(added.column(0).null_count(), 2);
}

#[test]
fn map_ids_cannot_swap_roles_and_list_elements_must_match() {
    let v3 = Some(FormatVersion::V3);
    let dates = Arc::new(Date32Array::from(vec![1, 2])) as ArrayRef;
    let values = Arc::new(Date32Array::from(vec![Some(3), None])) as ArrayRef;
    let offsets = OffsetBuffer::new(vec![0, 2, 2].into());
    let target = Type::Map(MapType::new(
        Arc::new(NestedField::map_key_element(2, PrimitiveType::Date.into())),
        Arc::new(NestedField::map_value_element(
            3,
            PrimitiveType::Date.into(),
            false,
        )),
    ));
    let map = |key, value| {
        let entries = StructArray::new(
            Fields::from(vec![
                field(key, "key", DataType::Date32, false),
                field(value, "value", DataType::Date32, true),
            ]),
            vec![dates.clone(), values.clone()],
            None,
        );
        Arc::new(MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            offsets.clone(),
            entries,
            None,
            false,
        )) as ArrayRef
    };
    let swapped = read(target.clone(), v3, map(3, 2)).unwrap_err();
    assert_eq!(swapped.kind(), ConnectorErrorKind::CorruptData);
    let output = read(target, v3, map(2, 3)).unwrap();
    let output = output.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(output.value_offsets(), [0, 2, 2]);
    assert_eq!(output.keys().to_data(), dates.to_data());
    assert_eq!(output.values().to_data(), values.to_data());

    let list = |id| {
        Arc::new(ListArray::new(
            Arc::new(field(id, "element", DataType::Date32, true)),
            offsets.clone(),
            values.clone(),
            None,
        )) as ArrayRef
    };
    let target = Type::List(ListType::new(Arc::new(NestedField::list_element(
        2,
        PrimitiveType::Date.into(),
        false,
    ))));
    let wrong = read(target.clone(), v3, list(3)).unwrap_err();
    assert_eq!(wrong.kind(), ConnectorErrorKind::CorruptData);
    let output = read(target, v3, list(2)).unwrap();
    let output = output.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(output.value_offsets(), [0, 2, 2]);
    assert_eq!(output.values().to_data(), values.to_data());
}
