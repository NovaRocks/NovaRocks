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
use parquet::data_type::{ByteArrayType, FixedLenByteArrayType, Int32Type, Int64Type};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

// Write the original logical annotation explicitly, including declarations
// that an Arrow-only fixture cannot distinguish.
pub(super) fn key<T: parquet::data_type::DataType>(
    h: &Harness,
    id: i32,
    column: &str,
    value: T::T,
) -> IcebergDeleteFile {
    let path = Path::new(&h.file_name).with_file_name(format!("key-{id}.parquet"));
    let schema = parse_message_type(&format!(
        "message delete_keys {{ required {column} = {id}; }}"
    ))
    .unwrap();
    let mut writer = SerializedFileWriter::new(
        fs::File::create(&path).unwrap(),
        Arc::new(schema),
        Default::default(),
    )
    .unwrap();
    let mut rows = writer.next_row_group().unwrap();
    let mut col = rows.next_column().unwrap().unwrap();
    col.typed::<T>().write_batch(&[value], None, None).unwrap();
    col.close().unwrap();
    rows.close().unwrap();
    writer.close().unwrap();
    equality_delete(&path, 1, vec![id])
}

fn positions(h: &Harness) -> IcebergDeleteFile {
    let path = Path::new(&h.file_name).with_file_name("pos.parquet");
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![h.file_name.as_str(), "other.orc"])),
            Arc::new(Int64Array::from(vec![2, 3])),
        ],
    )
    .unwrap();
    let mut out = ArrowWriter::try_new(fs::File::create(&path).unwrap(), schema, None).unwrap();
    out.write(&batch).unwrap();
    out.close().unwrap();
    IcebergDeleteFile::try_new(IcebergDeleteFileParams {
        partition_spec_id: 0,
        partition_data_json: r#"{"version":1,"values":[]}"#.to_owned(),
        content: IcebergDeleteFileContent::PositionDeletes,
        path: path.to_string_lossy().into_owned(),
        format: IcebergFileFormat::Parquet,
        record_count: 2,
        file_size_in_bytes: fs::metadata(path).unwrap().len() as i64,
        added_snapshot_id: None,
        equality_field_ids: vec![],
        row_position_lower_bound: None,
        row_position_upper_bound: None,
        data_sequence_number: 9,
        content_offset: None,
        content_size_in_bytes: None,
        referenced_data_file: None,
        decryption_data: None,
    })
    .unwrap()
}

fn remaining(
    h: &Harness,
    table: &IcebergTableHandle,
    delete: IcebergDeleteFile,
) -> Result<Vec<i64>, ConnectorError> {
    let split = build_split(
        &h.file_name,
        SplitOptions {
            deletes: vec![delete],
            ..whole(h)
        },
    );
    let mut scan = h.page_source(
        &split,
        table,
        &[metadata_handle(IcebergMetadataColumn::RowPosition)],
    )?;
    let mut result = vec![];
    while let Some(page) = scan.next_page()? {
        let (_, arrays) = page.into_columns().unwrap();
        result.extend_from_slice(
            arrays[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    let mut count = h.page_source(&split, table, &[])?;
    let mut rows = 0;
    while let Some(page) = count.next_page()? {
        assert_eq!(page.channel_count(), 0);
        rows += page.position_count();
    }
    assert_eq!(rows, result.len());
    Ok(result)
}

#[test]
fn deletes_apply_before_projection_on_every_absolute_stripe_range() {
    let schema = iceberg_schema();
    let id = id_column(&schema).remove(0);
    let cols = [
        id.clone(),
        id,
        metadata_handle(IcebergMetadataColumn::RowPosition),
        metadata_handle(IcebergMetadataColumn::RowId),
    ];
    for dv in [true, false] {
        let h = fixture("orders_ids");
        let table =
            versioned_table_handle(&schema, false, TupleDomain::all(), if dv { 3 } else { 2 });
        let delete = if dv {
            deletion_vector_of(&h, &[2])
        } else {
            positions(&h)
        };
        let eq = key::<Int32Type>(&h, 1, "int32 old_id", 12);
        for (start, end, visible) in [
            (0, 265, vec![0]),
            (265, h.file_size as i64, vec![3]),
            (0, h.file_size as i64, vec![0, 3]),
        ] {
            let split = build_split(
                &h.file_name,
                SplitOptions {
                    deletes: vec![delete.clone(), eq.clone()],
                    first_row_id: Some(1000),
                    start,
                    length: end - start,
                    ..whole(&h)
                },
            );
            let mut scan = h.page_source(&split, &table, &cols).unwrap();
            let ids = visible.iter().map(|v| v + 11).collect::<Vec<_>>();
            let lineage = visible.iter().map(|v| v + 1000).collect::<Vec<_>>();
            assert_eq!(
                drain_i64_columns(&mut scan, 4),
                [ids.clone(), ids, visible, lineage]
            );
        }
    }
    let h = fixture("orders_ids");
    let table = versioned_table_handle(&schema, false, TupleDomain::all(), 3);
    assert_eq!(
        remaining(&h, &table, deletion_vector_of(&h, &[0, 1, 3])).unwrap(),
        [2]
    );
}

#[test]
fn binary_deletes_check_only_selected_leaves_and_match_exact_bytes() {
    use PrimitiveType::*;
    let schema = scalar_schema(&[Long, Binary, Fixed(16), Uuid, Fixed(16), Time, Date]);
    let table = table_handle(&schema, false);
    for encoding in 0..4 {
        let h = fixture(&format!("scalars_{encoding}"));
        let bytes = (128_u8..144).collect::<Vec<_>>();
        for id in [2, 3, 4, 5] {
            let delete = if id == 2 {
                key::<ByteArrayType>(&h, id, "binary raw", bytes.clone().into())
            } else {
                let decl = if id == 4 {
                    "fixed_len_byte_array(16) raw (UUID)"
                } else {
                    "fixed_len_byte_array(16) raw"
                };
                key::<FixedLenByteArrayType>(&h, id, decl, bytes.clone().into())
            };
            let result = remaining(&h, &table, delete);
            if encoding % 2 == 1 {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), ConnectorErrorKind::CorruptData);
                assert!(err.message().contains("incompatible encoding"), "{err}");
            } else {
                assert_eq!(result.unwrap(), [1]);
            }
        }
        assert_eq!(
            remaining(&h, &table, key::<Int64Type>(&h, 1, "int64 id", 11)).unwrap(),
            [1, 2, 3]
        );
    }
    for (id, decl, width) in [
        (3, "fixed_len_byte_array(16) raw (UUID)", 16),
        (4, "fixed_len_byte_array(16) raw", 16),
        (3, "fixed_len_byte_array(15) raw", 15),
    ] {
        let h = fixture("scalars_0");
        let delete = key::<FixedLenByteArrayType>(
            &h,
            id,
            decl,
            (128_u8..128 + width).collect::<Vec<_>>().into(),
        );
        assert_eq!(
            remaining(&h, &table, delete).unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
    }
}

#[test]
fn temporal_deletes_preserve_adjustment_unit_and_trino_read_values() {
    use PrimitiveType::*;
    for (name, version, types, id, decl, value, expected) in [
        (
            "trino_events",
            2,
            [Long, Timestamp, Timestamptz],
            2,
            "int64 k (TIMESTAMP(MICROS,false))",
            1,
            vec![2, 3],
        ),
        (
            "trino_events",
            2,
            [Long, Timestamp, Timestamptz],
            3,
            "int64 k (TIMESTAMP(MICROS,true))",
            1,
            vec![0, 2, 3],
        ),
        (
            "trino_nano",
            3,
            [Long, TimestampNs, TimestamptzNs],
            2,
            "int64 k (TIMESTAMP(NANOS,false))",
            -3_999_999_999,
            vec![1, 2, 3],
        ),
        (
            "trino_nano",
            3,
            [Long, TimestampNs, TimestamptzNs],
            3,
            "int64 k (TIMESTAMP(NANOS,true))",
            -3_999_999_999,
            vec![1, 2, 3],
        ),
    ] {
        let h = fixture(name);
        let table =
            versioned_table_handle(&scalar_schema(&types), false, TupleDomain::all(), version);
        assert_eq!(
            remaining(&h, &table, key::<Int64Type>(&h, id, decl, value)).unwrap(),
            expected
        );
    }
    for decl in [
        "int64 k (TIMESTAMP(MICROS,true))",
        "int64 k (TIMESTAMP(NANOS,false))",
    ] {
        let h = fixture("trino_events");
        let table = table_handle(&scalar_schema(&[Long, Timestamp]), false);
        assert_eq!(
            remaining(&h, &table, key::<Int64Type>(&h, 2, decl, 1000))
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::CorruptData
        );
    }
    for (v, ty, kind) in [
        (2, Timestamp, ConnectorErrorKind::CorruptData),
        (3, Timestamp, ConnectorErrorKind::Unsupported),
        (3, TimestampNs, ConnectorErrorKind::Unsupported),
    ] {
        let h = fixture("trino_events");
        let table =
            versioned_table_handle(&scalar_schema(&[Long, ty]), false, TupleDomain::all(), v);
        let delete = key::<Int32Type>(&h, 2, "int32 k (DATE)", 0);
        assert_eq!(remaining(&h, &table, delete).unwrap_err().kind(), kind);
    }
    let table = table_handle(
        &scalar_schema(&[Long, Binary, Fixed(16), Uuid, Fixed(16), Time]),
        false,
    );
    for (decl, valid) in [
        ("int64 k (TIME(MICROS,false))", true),
        ("int64 k (TIME(MICROS,true))", false),
    ] {
        let h = fixture("scalars_0");
        let result = remaining(&h, &table, key::<Int64Type>(&h, 6, decl, 1));
        if valid {
            assert_eq!(result.unwrap(), [0, 2, 3]);
        } else {
            assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::CorruptData);
        }
    }
}

#[test]
fn overlapping_composite_key_uses_the_hidden_suffix_and_the_predicate_uses_the_prefix() {
    let h = fixture("scalars_2");
    let schema = scalar_schema(&[PrimitiveType::Long, PrimitiveType::Binary]);
    let id = projected(&schema, &[1]).remove(0);
    let predicate = TupleDomain::with_column_domains(
        [(
            id.clone(),
            Domain::single_value(ConnectorValue::BigInt(12)).unwrap(),
        )]
        .into(),
    )
    .unwrap();
    let table = table_handle_with_predicate(&schema, predicate);
    let path = Path::new(&h.file_name).with_file_name("keys.parquet");
    let field = |name: &str, ty, number: i32| {
        Field::new(name, ty, true).with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.to_owned(), number.to_string())]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
        )
    };
    let keys = Arc::new(ArrowSchema::new(vec![
        field("b", DataType::Binary, 2),
        field("original", DataType::Int64, 1),
        field("payload", DataType::Float32, 9),
    ]));
    let batch = RecordBatch::try_new(
        keys.clone(),
        vec![
            Arc::new(arrow::array::BinaryArray::from(vec![None::<&[u8]>])),
            Arc::new(Int64Array::from(vec![12])),
            Arc::new(arrow::array::Float32Array::from(vec![0.5])),
        ],
    )
    .unwrap();
    let mut out = ArrowWriter::try_new(fs::File::create(&path).unwrap(), keys, None).unwrap();
    out.write(&batch).unwrap();
    out.close().unwrap();
    let split = build_split(
        &h.file_name,
        SplitOptions {
            deletes: vec![equality_delete(&path, 1, vec![1, 2])],
            ..whole(&h)
        },
    );
    let cols = [id.clone(), id];
    let mut scan = h.page_source(&split, &table, &cols).unwrap();
    assert!(scan.next_page().unwrap().is_none());
    let mut all = h
        .page_source(&split, &table_handle(&schema, false), &cols)
        .unwrap();
    assert_eq!(
        drain_i64_columns(&mut all, 2),
        [vec![11, 13, 14], vec![11, 13, 14]]
    );
}

#[test]
fn hidden_identity_keys_use_partition_bytes_and_ticks_without_physical_conversion() {
    use PrimitiveType::*;
    let bytes = (0_u8..16).collect::<Vec<_>>();
    for (ty, part) in [
        (Time, serde_json::json!({"long":1})),
        (Timestamp, serde_json::json!({"long":-999999})),
        (Fixed(16), serde_json::json!({"binary":bytes})),
        (
            Uuid,
            serde_json::json!({"uuid":"000102030405060708090a0b0c0d0e0f"}),
        ),
    ] {
        let h = fixture("orders_ids");
        let delete = match ty {
            Time => key::<Int64Type>(&h, 2, "int64 k (TIME(MICROS,false))", 1),
            Timestamp => key::<Int64Type>(&h, 2, "int64 k (TIMESTAMP(MICROS,false))", -999999),
            Fixed(_) => key::<FixedLenByteArrayType>(
                &h,
                2,
                "fixed_len_byte_array(16) k",
                bytes.clone().into(),
            ),
            Uuid => key::<FixedLenByteArrayType>(
                &h,
                2,
                "fixed_len_byte_array(16) k (UUID)",
                bytes.clone().into(),
            ),
            _ => unreachable!(),
        };
        let mut delete = delete.to_proto();
        delete.partition_data_json = serde_json::json!({"version":1,"values":[part]}).to_string();
        let split = build_split(
            &h.file_name,
            SplitOptions {
                partition_data_json: delete.partition_data_json.clone(),
                deletes: vec![IcebergDeleteFile::from_proto(&delete).unwrap()],
                ..whole(&h)
            },
        );
        let table = table_handle(&scalar_schema(&[Long, ty]), true);
        let mut scan = h.page_source(&split, &table, &[]).unwrap();
        assert!(scan.next_page().unwrap().is_none());
    }
}

#[test]
fn stored_lineage_after_deletion_is_not_reassigned() {
    let h = fixture("lineage");
    let table = versioned_table_handle(&iceberg_schema(), false, TupleDomain::all(), 3);
    let split = build_split(
        &h.file_name,
        SplitOptions {
            first_row_id: Some(1000),
            deletes: vec![deletion_vector_of(&h, &[2])],
            ..whole(&h)
        },
    );
    let mut scan = h
        .page_source(
            &split,
            &table,
            &[
                metadata_handle(IcebergMetadataColumn::RowId),
                metadata_handle(IcebergMetadataColumn::RowPosition),
            ],
        )
        .unwrap();
    assert_eq!(
        drain_i64_columns(&mut scan, 2),
        [vec![70, 1001, 900], vec![0, 1, 3]]
    );
}

fn matching(column: IcebergColumnHandle, value: i64) -> TupleDomain<IcebergColumnHandle> {
    let domain = Domain::single_value(ConnectorValue::BigInt(value)).unwrap();
    TupleDomain::with_column_domains([(column, domain)].into_iter().collect()).unwrap()
}

#[test]
fn pruning_preserves_absolute_deletes_and_inherited_row_ids() {
    let schema = iceberg_schema();
    let id = id_column(&schema).remove(0);
    let position = metadata_handle(IcebergMetadataColumn::RowPosition);
    let lineage = metadata_handle(IcebergMetadataColumn::RowId);
    let range = novarocks_connector_types::Range::try_new(
        ConnectorValueType::BigInt,
        Bound::Inclusive(ConnectorValue::BigInt(13)),
        Bound::Unbounded,
    )
    .unwrap();
    let domain = Domain::new(
        novarocks_connector_types::ValueSet::of_ranges(ConnectorValueType::BigInt, vec![range])
            .unwrap(),
        false,
    );
    let predicate =
        TupleDomain::with_column_domains([(id.clone(), domain)].into_iter().collect()).unwrap();
    for dv in [false, true] {
        let h = fixture("orders_ids");
        let delete = if dv {
            deletion_vector_of(&h, &[2])
        } else {
            positions(&h)
        };
        let split = build_split(
            &h.file_name,
            SplitOptions {
                deletes: vec![delete, key::<Int32Type>(&h, 1, "int32 old_id", 12)],
                first_row_id: Some(1000),
                ..whole(&h)
            },
        );
        for (filter, expected, skipped) in [
            (TupleDomain::all(), [vec![0, 3], vec![1000, 1003]], 0),
            (predicate.clone(), [vec![3], vec![1003]], 1),
        ] {
            let table = versioned_table_handle(&schema, false, filter, if dv { 3 } else { 2 });
            let mut columns = vec![position.clone(), lineage.clone()];
            let mut expected = Vec::from(expected);
            if skipped != 0 {
                // The residual filter must use an output channel. An equality
                // delete alone is allowed to read this key privately.
                columns.push(id.clone());
                expected.push(vec![14]);
            }
            let mut scan = h.page_source(&split, &table, &columns).unwrap();
            assert_eq!(drain_i64_columns(&mut scan, columns.len()), expected);
            let file = scan.metrics().file;
            assert_eq!(
                (
                    file.orc_stripes_considered,
                    file.orc_stripes_pruned,
                    file.orc_stripes_opened
                ),
                (2, skipped, 2 - skipped)
            );
        }
    }
    let h = fixture("lineage");
    let split = build_split(
        &h.file_name,
        SplitOptions {
            first_row_id: Some(1000),
            ..whole(&h)
        },
    );
    // 1001 is outside the stored [70, 900] interval but inherited by row 1.
    let table = versioned_table_handle(&schema, false, matching(lineage.clone(), 1001), 3);
    let mut scan = h.page_source(&split, &table, &[position, lineage]).unwrap();
    assert_eq!(drain_i64_columns(&mut scan, 2), [vec![1], vec![1001]]);
    assert_eq!(scan.metrics().file.orc_stripes_pruned, 0);
}

#[test]
fn hidden_binary_key_encoding_is_checked_only_in_retained_stripes() {
    let h = fixture("pruning_binary");
    let schema = scalar_schema(&[PrimitiveType::Long, PrimitiveType::Binary]);
    let cols = projected(&schema, &[1]);
    let split = build_split(
        &h.file_name,
        SplitOptions {
            deletes: vec![key::<ByteArrayType>(
                &h,
                2,
                "binary k",
                b"a".to_vec().into(),
            )],
            ..whole(&h)
        },
    );
    let table = versioned_table_handle(&schema, false, matching(cols[0].clone(), 12), 2);
    let mut scan = h.page_source(&split, &table, &cols).unwrap();
    assert_eq!(drain_i64_columns(&mut scan, 1), [vec![12]]);
    assert_eq!(scan.metrics().file.orc_stripes_pruned, 1);
    let table = versioned_table_handle(&schema, false, matching(cols[0].clone(), 14), 2);
    let mut scan = h.page_source(&split, &table, &cols).unwrap();
    let err = scan.next_page().expect_err("invalid retained encoding");
    assert_eq!(err.kind(), ConnectorErrorKind::CorruptData);
    assert!(err.message().contains("incompatible encoding"), "{err}");
}
