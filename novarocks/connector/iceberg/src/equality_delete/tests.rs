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

//! Inspect field binding and canonical parts before they enter the shared table.

use super::*;
use crate::delete_semantics::{CanonicalScalar, EqualityFieldGroup};
use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use arrow::array::{ArrayRef, FixedSizeBinaryArray, StringArray};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[test]
fn equality_delete_reader_ignores_bad_arrow_hint_and_binds_real_ids() {
    use novarocks_fs::{
        FileCancellation, FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner,
    };
    use parquet::arrow::ArrowWriter;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("equality.parquet");
    let data = batch(vec![(
        17,
        Arc::new(Int64Array::from(vec![Some(7), None, Some(7)])),
    )]);
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), data.schema(), None).unwrap();
    writer.write(&data).unwrap();
    writer.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
        parquet::arrow::ARROW_SCHEMA_META_KEY.to_owned(),
        "not-an-arrow-schema".to_owned(),
    ));
    writer.close().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let location = path.to_string_lossy();
    let access = FsAccessResolver::new()
        .resolve_location(
            novarocks_connector_types::StorageAccessDomainId::from_bytes([18; 32]),
            location.as_ref(),
            None,
        )
        .unwrap();
    let context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: None,
        runtime: Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        io_spawner: Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        range: None,
    };
    let spec = IcebergDeleteFileSpec {
        path: location.to_string(),
        file_format: IcebergFileFormat::Parquet,
        file_content: IcebergFileContent::EqualityDeletes,
        length: Some(std::fs::metadata(&path).unwrap().len()),
        content_offset: None,
        content_size_in_bytes: None,
        referenced_data_file: None,
    };
    let fields = group(&[17], &[PrimitiveType::Long]);
    let mut keys = HashSet::new();
    let mut rows = 0;
    runtime
        .block_on(visit_bound_equality_batches(
            &spec,
            &fields,
            &access,
            &context,
            crate::file_reader::default_reader_sizing().into(),
            |batch| {
                rows += batch.num_rows();
                keys.extend(bound_equality_keys(&batch, &fields).unwrap());
                std::future::ready(Ok(()))
            },
        ))
        .unwrap();
    assert_eq!(rows, 3);
    assert_eq!(
        keys,
        HashSet::from([vec![Some(CanonicalScalar::Long(7))], vec![None]])
    );
}

#[test]
fn physical_reader_binding_reuses_indices_and_rejects_changed_batch_schema() {
    let group = group(&[1], &[PrimitiveType::Long]);
    let first = batch(vec![
        (2, Arc::new(StringArray::from(vec!["x"]))),
        (1, Arc::new(Int64Array::from(vec![7]))),
    ]);
    let bound = EqualityColumnBinding::bind(first.schema(), &group).unwrap();
    assert_eq!(
        bound.keys(&first).unwrap(),
        vec![vec![Some(CanonicalScalar::Long(7))]]
    );
    let next = RecordBatch::try_new(
        Arc::new(first.schema().as_ref().clone()),
        vec![
            Arc::new(StringArray::from(vec!["y"])),
            Arc::new(Int64Array::from(vec![8])),
        ],
    )
    .unwrap();
    assert_eq!(
        bound.keys(&next).unwrap(),
        vec![vec![Some(CanonicalScalar::Long(8))]]
    );
    let reordered = batch(vec![
        (1, Arc::new(Int64Array::from(vec![7]))),
        (2, Arc::new(StringArray::from(vec!["x"]))),
    ]);
    assert!(
        bound
            .keys(&reordered)
            .unwrap_err()
            .contains("schema changed")
    );
    let widened = batch(vec![
        (2, Arc::new(StringArray::from(vec!["x"]))),
        (1, Arc::new(Int32Array::from(vec![7]))),
    ]);
    assert!(bound.keys(&widened).unwrap_err().contains("schema changed"));
}

fn group(ids: &[i32], types: &[PrimitiveType]) -> EqualityFieldGroup {
    let schema = Schema::builder()
        .with_fields(
            ids.iter()
                .zip(types)
                .map(|(id, ty)| {
                    Arc::new(NestedField::optional(
                        *id,
                        format!("column_{id}"),
                        Type::Primitive(ty.clone()),
                    ))
                })
                .collect::<Vec<_>>(),
        )
        .build()
        .unwrap();
    EqualityFieldGroup::bind(ids, &schema).unwrap()
}
fn batch(fields: Vec<(i32, ArrayRef)>) -> RecordBatch {
    let schema = arrow::datatypes::Schema::new(
        fields
            .iter()
            .map(|(id, array)| {
                Field::new(format!("renamed_{id}"), array.data_type().clone(), true).with_metadata(
                    HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]),
                )
            })
            .collect::<Vec<_>>(),
    );
    RecordBatch::try_new(
        Arc::new(schema),
        fields.into_iter().map(|(_, a)| a).collect(),
    )
    .unwrap()
}
#[test]
fn canonical_keys_preserve_null_signed_zero_and_canonicalize_nan_payloads() {
    let g = group(&[4], &[PrimitiveType::Double]);
    let values = Float64Array::from(vec![
        None,
        Some(0.0),
        Some(-0.0),
        Some(f64::from_bits(0x7ff8_0000_0000_0001)),
        Some(f64::from_bits(0xfff8_0000_0000_0123)),
    ]);
    let keys = bound_equality_keys(&batch(vec![(4, Arc::new(values))]), &g).unwrap();
    assert_eq!(keys[0], vec![None]);
    assert_ne!(keys[1], keys[2]);
    assert_eq!(keys[3], keys[4]);
    assert_ne!(keys[0], keys[3]);
}
#[test]
fn promoted_historical_and_current_physical_keys_are_identical() {
    let g = group(&[1, 4], &[PrimitiveType::Long, PrimitiveType::Double]);
    let old = batch(vec![
        (
            4,
            Arc::new(Float32Array::from(vec![Some(1.5), None, Some(f32::NAN)])),
        ),
        (1, Arc::new(Int32Array::from(vec![7, 8, 9]))),
    ]);
    let current = batch(vec![
        (1, Arc::new(Int64Array::from(vec![7, 8, 9]))),
        (
            4,
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(f64::NAN)])),
        ),
    ]);
    assert_eq!(
        bound_equality_keys(&old, &g).unwrap(),
        bound_equality_keys(&current, &g).unwrap()
    );
}
#[test]
fn field_binding_never_falls_back_to_name_or_ambiguous_id() {
    let g = group(&[1], &[PrimitiveType::Long]);
    let missing = RecordBatch::try_new(
        Arc::new(arrow::datatypes::Schema::new(vec![Field::new(
            "column_1",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    assert!(
        bound_equality_keys(&missing, &g)
            .unwrap_err()
            .contains("exactly once")
    );
    let duplicate = batch(vec![
        (1, Arc::new(Int64Array::from(vec![7]))),
        (1, Arc::new(Int64Array::from(vec![7]))),
    ]);
    assert!(
        bound_equality_keys(&duplicate, &g)
            .unwrap_err()
            .contains("exactly once")
    );
    let wrong = batch(vec![(1, Arc::new(StringArray::from(vec!["7"])))]);
    assert!(bound_equality_keys(&wrong, &g).is_err());
    let all_null_wrong_type = batch(vec![(1, Arc::new(StringArray::from(vec![None::<&str>])))]);
    assert!(bound_equality_keys(&all_null_wrong_type, &g).is_err());
    let empty_wrong_type = batch(vec![(1, Arc::new(StringArray::from(Vec::<&str>::new())))]);
    assert!(bound_equality_keys(&empty_wrong_type, &g).is_err());
}
#[test]
fn uuid_decimal_and_time_keys_respect_bound_physical_semantics() {
    let uuid = FixedSizeBinaryArray::try_from_iter([&[1u8; 16][..]].into_iter()).unwrap();
    let decimal = Decimal128Array::from(vec![123i128])
        .with_precision_and_scale(10, 2)
        .unwrap();
    let b = batch(vec![
        (1, Arc::new(uuid)),
        (2, Arc::new(decimal)),
        (3, Arc::new(TimestampMicrosecondArray::from(vec![123_000]))),
    ]);
    let g = group(
        &[1, 2, 3],
        &[
            PrimitiveType::Uuid,
            PrimitiveType::Decimal {
                precision: 10,
                scale: 2,
            },
            PrimitiveType::Timestamp,
        ],
    );
    assert_eq!(
        bound_equality_keys(&b, &g).unwrap(),
        vec![vec![
            Some(CanonicalScalar::Uuid(u128::from_be_bytes([1; 16]))),
            Some(CanonicalScalar::Decimal(123)),
            Some(CanonicalScalar::Long(123_000))
        ]]
    );
    let wrong_scale = batch(vec![(
        2,
        Arc::new(
            Decimal128Array::from(vec![123])
                .with_precision_and_scale(10, 3)
                .unwrap(),
        ),
    )]);
    assert!(
        bound_equality_keys(
            &wrong_scale,
            &group(
                &[2],
                &[PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2
                }]
            )
        )
        .is_err()
    );
    assert!(matches!(
        canonical_equality_value(
            &TimestampMillisecondArray::from(vec![123]),
            0,
            &PrimitiveType::Timestamp
        )
        .unwrap(),
        EqualityPart::Long(123_000)
    ));
    let precision_loss = batch(vec![(
        3,
        Arc::new(TimestampNanosecondArray::from(vec![1001])),
    )]);
    assert!(
        bound_equality_keys(&precision_loss, &group(&[3], &[PrimitiveType::Timestamp])).is_err()
    );
    let overflow = batch(vec![(
        3,
        Arc::new(TimestampSecondArray::from(vec![i64::MAX])),
    )]);
    assert!(bound_equality_keys(&overflow, &group(&[3], &[PrimitiveType::Timestamp])).is_err());
}
#[test]
fn scalar_integer_semantic_pages_match_storage_int_canonical_keys() {
    for resolved in [PrimitiveType::Int, PrimitiveType::Long] {
        let g = group(&[17], &[resolved]);
        let storage = batch(vec![(
            17,
            Arc::new(Int32Array::from(vec![Some(-128), None])),
        )]);
        let deleted = bound_equality_keys(&storage, &g).unwrap();
        let delete_set = deleted.iter().cloned().collect::<HashSet<_>>();
        for array in [
            Arc::new(Int8Array::from(vec![Some(-128), Some(127), None])) as ArrayRef,
            Arc::new(Int16Array::from(vec![Some(-128), Some(127), None])) as ArrayRef,
        ] {
            let page = batch(vec![(17, array)]);
            assert!(EqualityColumnBinding::bind(page.schema(), &g).is_err());
            let keys = EqualityColumnBinding::bind_materialized_page(page.schema(), &g)
                .unwrap()
                .keys(&page)
                .unwrap();
            assert_eq!(keys[0], deleted[0]);
            assert_eq!(keys[2], deleted[1]);
            assert_eq!(
                keys.iter()
                    .map(|key| !delete_set.contains(key))
                    .collect::<Vec<_>>(),
                vec![false, true, false]
            );
        }
    }
}
#[test]
fn physical_binding_rejects_empty_and_all_null_narrow_carriers() {
    for resolved in [PrimitiveType::Int, PrimitiveType::Long] {
        let g = group(&[17], &[resolved]);
        for array in [
            Arc::new(Int8Array::from(vec![None::<i8>])) as ArrayRef,
            Arc::new(Int16Array::from(vec![None::<i16>])) as ArrayRef,
            Arc::new(Int8Array::from(Vec::<Option<i8>>::new())) as ArrayRef,
            Arc::new(Int16Array::from(Vec::<Option<i16>>::new())) as ArrayRef,
        ] {
            let page = batch(vec![(17, array)]);
            assert!(EqualityColumnBinding::bind(page.schema(), &g).is_err());
            let keys = EqualityColumnBinding::bind_materialized_page(page.schema(), &g)
                .unwrap()
                .keys(&page)
                .unwrap();
            assert_eq!(keys, vec![vec![None]; page.num_rows()]);
        }
    }
    let wrong_group = group(&[17], &[PrimitiveType::Double]);
    let page = batch(vec![(17, Arc::new(Int8Array::from(vec![None::<i8>])))]);
    assert!(EqualityColumnBinding::bind_materialized_page(page.schema(), &wrong_group).is_err());
}

#[test]
fn borrowed_composite_keys_share_canonical_parts_across_views_and_dictionary_values() {
    use arrow::array::{BinaryArray, BinaryViewArray, DictionaryArray, StringViewArray};
    use arrow::datatypes::Int32Type;
    let group = group(&[1, 2], &[PrimitiveType::String, PrimitiveType::Binary]);
    let text = vec![
        Some("a longer dictionary value"),
        Some("雪"),
        None,
        None,
        Some(""),
    ];
    let bytes = vec![
        Some(&b"\x00\xff"[..]),
        None,
        Some(&b""[..]),
        None,
        Some(&b"longer than inline"[..]),
    ];
    let plain = batch(vec![
        (1, Arc::new(StringArray::from(text.clone()))),
        (2, Arc::new(BinaryArray::from(bytes.clone()))),
    ]);
    let physical = EqualityColumnBinding::bind(plain.schema(), &group).unwrap();
    let mut expected = physical.rows_after_schema_validation(&plain).unwrap();

    let keys = Int32Array::from(vec![Some(1), Some(0), Some(2), None, Some(3)]);
    let values = vec![
        Some("雪"),
        Some("a longer dictionary value"),
        None,
        Some(""),
    ];
    for strings in [
        Arc::new(StringViewArray::from(text)) as ArrayRef,
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                keys.clone(),
                Arc::new(StringArray::from(values.clone())),
            )
            .unwrap(),
        ),
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(keys, Arc::new(StringViewArray::from(values)))
                .unwrap(),
        ),
    ] {
        let materialized = batch(vec![
            (2, Arc::new(BinaryViewArray::from(bytes.clone()))),
            (1, strings),
        ]);
        let binding =
            EqualityColumnBinding::bind_materialized_page(materialized.schema(), &group).unwrap();
        let mut actual = binding.rows_after_schema_validation(&materialized).unwrap();
        for row in 0..plain.num_rows() {
            assert_eq!(actual.key(row).unwrap(), expected.key(row).unwrap());
        }
        assert_eq!(
            actual.key(2).unwrap(),
            &[EqualityPart::Null, EqualityPart::Binary(&b""[..])]
        );
        assert_eq!(
            actual.key(3).unwrap(),
            &[EqualityPart::Null, EqualityPart::Null]
        );
    }
}
