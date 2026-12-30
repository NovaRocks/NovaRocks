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

//! Independent PyArrow bytes with fixed stripe boundaries. Each reader owns
//! a temporary file and is driven through the normal connector stream.
use super::*;

mod deletes;
mod nested;

fn fixture(name: &str) -> Harness {
    let input = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/orc")
        .join(format!("{name}.orc"));
    file_harness(|path| fs::copy(input, path).unwrap(), |_| vec![])
}

fn whole(h: &Harness) -> SplitOptions {
    SplitOptions {
        format: IcebergFileFormat::Orc,
        ..SplitOptions::whole_file(h.file_size, 4)
    }
}

// Variable-width values may split a stripe across several output pages.
fn drain_columns(scan: &mut DrivenStream<'_>, count: usize) -> Vec<ArrayRef> {
    let mut chunks = vec![Vec::new(); count];
    while let Some(page) = scan.next_page().unwrap() {
        let (_, arrays) = page.into_columns().unwrap();
        assert_eq!(arrays.len(), count);
        for (values, array) in chunks.iter_mut().zip(arrays) {
            values.push(array);
        }
    }
    chunks
        .into_iter()
        .map(|values| {
            let refs: Vec<_> = values.iter().map(|array| array.as_ref()).collect();
            let array = arrow::compute::concat(&refs).unwrap();
            assert_eq!(array.len(), 4);
            array
        })
        .collect()
}

#[test]
fn physical_stripe_boundaries_and_repeated_projection_preserve_absolute_positions() {
    let h = fixture("orders_ids");
    let schema = iceberg_schema();
    let table = table_handle(&schema, false);
    let id = id_column(&schema).remove(0);
    let columns = [
        id.clone(),
        metadata_handle(IcebergMetadataColumn::RowPosition),
        id,
    ];
    for (start, end, ids, positions) in [
        (0, 265, vec![11, 12], vec![0, 1]),
        (265, h.file_size as i64, vec![13, 14], vec![2, 3]),
        (4, 265, vec![], vec![]),
        (
            0,
            h.file_size as i64,
            vec![11, 12, 13, 14],
            vec![0, 1, 2, 3],
        ),
    ] {
        let split = build_split(
            &h.file_name,
            SplitOptions {
                start,
                length: end - start,
                ..whole(&h)
            },
        );
        let mut scan = h.page_source(&split, &table, &columns).unwrap();
        assert_eq!(
            drain_i64_columns(&mut scan, 3),
            [ids.clone(), positions, ids.clone()]
        );
        let mut count = h.page_source(&split, &table, &[]).unwrap();
        let mut rows = 0;
        while let Some(page) = count.next_page().unwrap() {
            assert_eq!(page.channel_count(), 0);
            rows += page.position_count();
        }
        assert_eq!(rows, ids.len());
    }
}

#[test]
fn every_opened_segment_checks_the_file_record_count_before_yielding() {
    let h = fixture("orders_ids");
    let schema = iceberg_schema();
    let table = table_handle(&schema, false);
    for file_record_count in [3, 5] {
        for (start, end, columns) in [
            (0, h.file_size as i64, id_column(&schema)),
            (265, h.file_size as i64, vec![]),
            (4, 265, vec![]),
        ] {
            let split = build_split(
                &h.file_name,
                SplitOptions {
                    start,
                    length: end - start,
                    file_record_count,
                    ..whole(&h)
                },
            );
            let mut scan = h.page_source(&split, &table, &columns).unwrap();
            let error = scan.next_page().expect_err("record count mismatch");
            assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
            assert!(error.message().contains("manifest declares"), "{error}");
        }
    }
}

#[test]
fn stored_and_inherited_lineage_can_be_mixed_per_column_and_row() {
    let h = fixture("lineage");
    let schema = iceberg_schema();
    let table = table_handle(&schema, false);
    let columns = [
        metadata_handle(IcebergMetadataColumn::RowId),
        metadata_handle(IcebergMetadataColumn::LastUpdatedSequenceNumber),
    ];
    let split = build_split(
        &h.file_name,
        SplitOptions {
            first_row_id: Some(1000),
            ..whole(&h)
        },
    );
    let mut scan = h.page_source(&split, &table, &columns).unwrap();
    assert_eq!(
        drain_i64_columns(&mut scan, 2),
        [vec![70, 1001, 1002, 900], vec![3, 8, 9, 3]]
    );
    let split = build_split(&h.file_name, whole(&h));
    let mut scan = h.page_source(&split, &table, &columns).unwrap();
    let arrays = drain_columns(&mut scan, 2);
    let values = |index: usize| {
        arrays[index]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(values(0), [Some(70), None, None, Some(900)]);
    assert_eq!(values(1), [Some(3), Some(8), Some(9), Some(3)]);
}

#[test]
fn whole_file_constants_need_no_object_but_cannot_bypass_delete_or_type_checks() {
    let h = fixture("orders_ids");
    let schema = iceberg_schema();
    let table = table_handle(&schema, true);
    let path = "s3://bucket/not-present.orc";
    let opts = || SplitOptions {
        partition_data_json: r#"{"version":1,"values":[{"string":"emea"}]}"#.to_owned(),
        ..whole(&h)
    };
    let split = build_split(path, opts());
    let region = IcebergColumnHandle::base_column_of(&schema, 2).unwrap();
    for columns in [vec![], vec![region]] {
        let mut scan = h.page_source(&split, &table, &columns).unwrap();
        assert_eq!(scan.next_page().unwrap().unwrap().position_count(), 4);
        assert!(scan.next_page().unwrap().is_none());
    }
    let date = NestedField::optional(2, "region", Type::Primitive(PrimitiveType::Date));
    let date_col = IcebergColumnHandle::base_column(&date).unwrap();
    let date_schema = IcebergSchema::builder()
        .with_fields([Arc::clone(&schema.as_struct().fields()[0]), Arc::new(date)])
        .build()
        .unwrap();
    let date_table = table_handle(&date_schema, true);
    for columns in [
        vec![date_col.clone()],
        vec![date_col, id_column(&schema).remove(0)],
    ] {
        let day_split = build_split(
            &h.file_name,
            SplitOptions {
                partition_data_json: r#"{"version":1,"values":[{"int":-1}]}"#.to_owned(),
                ..whole(&h)
            },
        );
        let mut scan = h.page_source(&day_split, &date_table, &columns).unwrap();
        let mut count = 0;
        while let Some(page) = scan.next_page().unwrap() {
            let (rows, values) = page.into_columns().unwrap();
            let dates = values[0].as_any().downcast_ref::<Date32Array>().unwrap();
            assert!(dates.iter().all(|v| v == Some(-1)));
            count += rows;
        }
        assert_eq!(count, 4);
    }
    let mut delete = equality_delete_of(&h, &["emea"]).to_proto();
    delete.partition_data_json = opts().partition_data_json;
    let split = build_split(
        &h.file_name,
        SplitOptions {
            deletes: vec![IcebergDeleteFile::from_proto(&delete).unwrap()],
            ..opts()
        },
    );
    let mut scan = h.page_source(&split, &table, &[]).unwrap();
    assert!(scan.next_page().unwrap().is_none());
}

#[test]
fn a_hidden_predicate_uses_the_assigned_slot_in_a_mixed_snapshot() {
    let schema = iceberg_schema();
    let id = id_column(&schema).remove(0);
    let predicate = TupleDomain::with_column_domains(
        [(
            id.clone(),
            Domain::single_value(ConnectorValue::BigInt(11)).unwrap(),
        )]
        .into(),
    )
    .unwrap();
    let table = table_handle_with_predicate(&schema, predicate);
    let o = fixture("orders_ids");
    let p = harness(3);
    let mut rows = Vec::new();
    for (h, opts) in [
        (&p, SplitOptions::whole_file(p.file_size, 12)),
        (&o, whole(&o)),
    ] {
        let split = build_split(&h.file_name, opts);
        let mut scan = h
            .page_source(
                &split,
                &table,
                &[
                    metadata_handle(IcebergMetadataColumn::RowPosition),
                    id.clone(),
                ],
            )
            .unwrap();
        rows.extend(drain_ids(&mut scan));
    }
    assert_eq!(rows, [11, 0]);
}

fn scalar_schema(types: &[PrimitiveType]) -> IcebergSchema {
    IcebergSchema::builder()
        .with_fields(types.iter().enumerate().map(|(index, ty)| {
            let id = i32::try_from(index + 1).unwrap();
            Arc::new(NestedField::optional(
                id,
                if id == 2 {
                    "region".to_owned()
                } else {
                    format!("c{id}")
                },
                ty.clone().into(),
            ))
        }))
        .build()
        .unwrap()
}

fn projected(schema: &IcebergSchema, ids: &[i32]) -> Vec<IcebergColumnHandle> {
    ids.iter()
        .map(|id| IcebergColumnHandle::base_column_of(schema, *id).unwrap())
        .collect()
}

fn ticks(array: &ArrayRef, ty: PrimitiveType) -> Vec<Option<i64>> {
    let declaration = crate::temporal::declaration(&ty).unwrap();
    let values = novarocks_value_arrays::decode::PreparedTemporalArray::bind(
        declaration,
        array.as_ref(),
        true,
    )
    .unwrap();
    (0..array.len())
        .map(|row| {
            values
                .value(row)
                .unwrap()
                .map(|v| crate::temporal::to_storage(declaration, v).unwrap())
        })
        .collect()
}

#[test]
fn trino_484_local_and_instant_writer_values_keep_their_distinct_seconds() {
    use PrimitiveType::*;
    let schema = scalar_schema(&[Long, Timestamp, Timestamptz, Time, Binary, Uuid, Date]);
    let h = fixture("trino_events");
    let split = build_split(&h.file_name, whole(&h));
    let handle = table_handle(&schema, false);
    let mut scan = h
        .page_source(&split, &handle, &projected(&schema, &[2, 3, 4, 5, 6, 7]))
        .unwrap();
    let cols = drain_columns(&mut scan, 6);
    assert_eq!(
        ticks(&cols[0], Timestamp),
        [Some(1), Some(1), Some(-1_999_999), None]
    );
    assert_eq!(
        ticks(&cols[1], Timestamptz),
        [Some(-1_999_999), Some(1), Some(-2_999_999), None]
    );
    assert_eq!(
        ticks(&cols[2], Time),
        [Some(1_500_000), Some(86_399_999_999), None, None]
    );
    let bytes = cols[3]
        .as_any()
        .downcast_ref::<arrow::array::BinaryViewArray>()
        .unwrap();
    let uuid = cols[4]
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(
        bytes.value(0),
        0x00112233445566778899aabbccddeeff_u128.to_be_bytes()
    );
    assert_eq!(bytes.value(0), uuid.value(0));
    assert!(uuid.is_null(1));
    assert!(bytes.value(1).is_empty());
    assert!(bytes.is_null(2));
    assert_eq!(
        cols[5]
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap()
            .value(0),
        11016
    );
}

#[test]
fn trino_484_reads_nanoseconds_across_the_epoch_and_dst() {
    use PrimitiveType::*;
    let schema = scalar_schema(&[Long, TimestampNs, TimestamptzNs]);
    let table = versioned_table_handle(&schema, false, TupleDomain::all(), 3);
    let h = fixture("trino_nano");
    let split = build_split(&h.file_name, whole(&h));
    let mut scan = h
        .page_source(&split, &table, &projected(&schema, &[2, 3]))
        .unwrap();
    let cols = drain_columns(&mut scan, 2);
    assert_eq!(
        ticks(&cols[0], TimestampNs),
        [
            Some(-3_999_999_999),
            Some(1_583_632_799_999_999_999),
            Some(1_583_636_400_000_000_001),
            None
        ]
    );
    assert_eq!(
        ticks(&cols[1], TimestamptzNs),
        [
            Some(-3_999_999_999),
            Some(1_583_650_799_999_999_999),
            Some(1_583_650_800_000_000_001),
            None
        ]
    );
}

#[test]
fn timestamp_identity_is_used_for_both_partition_only_and_mixed_reads() {
    use PrimitiveType::*;
    let schema = scalar_schema(&[Long, Timestamp]);
    let table = table_handle(&schema, true);
    let h = fixture("trino_events");
    for (json, value) in [(r#"{"long":-999999}"#, Some(-999999)), ("null", None)] {
        let split = build_split(
            &h.file_name,
            SplitOptions {
                partition_data_json: format!(r#"{{"version":1,"values":[{json}]}}"#),
                ..whole(&h)
            },
        );
        for ids in [&[2][..], &[2, 1][..]] {
            let mut scan = h
                .page_source(&split, &table, &projected(&schema, ids))
                .unwrap();
            let (_, columns) = scan.next_page().unwrap().unwrap().into_columns().unwrap();
            assert_eq!(ticks(&columns[0], Timestamp), [value; 4]);
        }
    }
}

#[test]
fn uuid_and_fixed_identity_preserve_partition_bytes_and_nulls() {
    use PrimitiveType::*;
    let h = fixture("orders_ids");
    let bytes: Vec<u8> = (0..16).collect();
    for (ty, encoded) in [
        (
            Uuid,
            serde_json::json!({"uuid": "000102030405060708090a0b0c0d0e0f"}),
        ),
        (Fixed(16), serde_json::json!({"binary": bytes})),
    ] {
        let schema = scalar_schema(&[Long, ty.clone()]);
        let table = table_handle(&schema, true);
        for value in [encoded, serde_json::Value::Null] {
            let split = build_split(
                &h.file_name,
                SplitOptions {
                    partition_data_json: serde_json::json!({"version":1, "values":[value]})
                        .to_string(),
                    ..whole(&h)
                },
            );
            for ids in [&[2][..], &[2, 1][..]] {
                let mut scan = h
                    .page_source(&split, &table, &projected(&schema, ids))
                    .unwrap();
                let mut seen = 0;
                while let Some(page) = scan.next_page().unwrap() {
                    let (rows, columns) = page.into_columns().unwrap();
                    for index in 0..rows {
                        let array = &columns[0];
                        assert_eq!(array.is_null(index), value.is_null());
                        if !value.is_null() {
                            let actual = if ty == Uuid {
                                array
                                    .as_any()
                                    .downcast_ref::<FixedSizeBinaryArray>()
                                    .unwrap()
                                    .value(index)
                            } else {
                                array
                                    .as_any()
                                    .downcast_ref::<arrow::array::BinaryViewArray>()
                                    .unwrap()
                                    .value(index)
                            };
                            assert_eq!(actual, bytes);
                        }
                    }
                    seen += rows;
                }
                assert_eq!(seen, 4);
            }
        }
    }
}

#[test]
fn binary_encoding_is_checked_for_each_projected_binary_kind_only() {
    use PrimitiveType::*;
    let schema = scalar_schema(&[Long, Binary, Fixed(16), Uuid, Fixed(16), Time, Date]);
    let table = table_handle(&schema, false);
    let expected = (128_u8..144).collect::<Vec<_>>();
    for encoding in 0..4 {
        let h = fixture(&format!("scalars_{encoding}"));
        let split = build_split(&h.file_name, whole(&h));
        for id in [2, 3, 4, 5] {
            let mut scan = h
                .page_source(&split, &table, &projected(&schema, &[id]))
                .unwrap();
            if encoding % 2 == 1 {
                let err = scan.next_page().unwrap_err();
                assert_eq!(err.kind(), ConnectorErrorKind::CorruptData);
                assert!(err.message().contains("incompatible encoding"), "{err}");
                continue;
            }
            let columns = drain_columns(&mut scan, 1);
            let values = &columns[0];
            assert!(values.is_null(1));
            for row in [0, 2, 3] {
                let bytes = if id == 4 {
                    values
                        .as_any()
                        .downcast_ref::<FixedSizeBinaryArray>()
                        .unwrap()
                        .value(row)
                } else {
                    values
                        .as_any()
                        .downcast_ref::<arrow::array::BinaryViewArray>()
                        .unwrap()
                        .value(row)
                };
                assert_eq!(bytes, expected);
            }
        }
        let mut scan = h
            .page_source(&split, &table, &projected(&schema, &[1, 6, 7]))
            .unwrap();
        let values = drain_columns(&mut scan, 3);
        assert_eq!(
            ticks(&values[1], Time),
            [Some(0), Some(1), Some(86_399_999_999), Some(1_234_567)]
        );
        assert_eq!(
            values[2]
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap()
                .value(3),
            120530
        );
    }
}
