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

//! Inspect original physical-root slots and the binding's choice of sources
//! before a page source hides field IDs and the projection order.

use arrow::array::{AsArray, Float32Array, Int8Array, Int16Array};
use arrow::datatypes::{Float64Type, Int32Type, Int64Type};
use novarocks_connector_types::ConnectorErrorKind::{CorruptData, Unsupported};
use novarocks_fs::{OrcFileFacts, OrcType};

use super::*;

fn node(kind: i32, id: Option<i32>) -> OrcType {
    OrcType {
        kind,
        subtypes: vec![],
        field_names: vec![],
        maximum_length: None,
        precision: None,
        scale: None,
        attributes: id
            .into_iter()
            .map(|n| (Some("iceberg.id".to_owned()), Some(n.to_string())))
            .collect(),
    }
}

fn structure(id: Option<i32>, children: &[(&str, u32)]) -> OrcType {
    OrcType {
        subtypes: children.iter().map(|c| c.1).collect(),
        field_names: children.iter().map(|c| c.0.to_owned()).collect(),
        ..node(12, id)
    }
}

fn attribute(column: &mut OrcType, key: &str, value: &str) {
    column
        .attributes
        .push((Some(key.to_owned()), Some(value.to_owned())));
}

fn file(types: Vec<OrcType>) -> Result<SchemaRef, ConnectorError> {
    orc_file_schema(&OrcFileFacts {
        version: vec![0, 12],
        writer: None,
        writer_version: None,
        software_version: None,
        calendar: None,
        compression: None,
        compression_block_size: None,
        types,
        stripes: vec![],
    })
}

fn split() -> IcebergSplitFacts<'static> {
    IcebergSplitFacts {
        partition_path: None,
        modified_micros: None,
        path: "orders.orc",
        file_first_row_id: None,
        data_sequence_number: None,
    }
}

#[test]
fn binds_renamed_and_reordered_roots_without_using_names_or_decoder_ids() {
    let table = IcebergSchema::builder()
        .with_fields([
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "amount", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(3, "delta", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(4, "price", Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()
        .unwrap();
    let mut number = node(1, Some(1));
    attribute(&mut number, "iceberg.required", "true");
    let schema = file(vec![
        structure(
            None,
            &[
                ("id", 1),
                ("future", 2),
                ("old_id", 3),
                ("discount", 4),
                ("price", 5),
            ],
        ),
        node(1, Some(2)),
        node(99, Some(9)),
        number,
        node(2, Some(3)),
        node(5, Some(4)),
    ])
    .unwrap();
    assert!(!schema.field(2).is_nullable());
    let columns = [1, 2, 1, 3, 4].map(|id| handle(&table, id));
    admit_orc_columns(&columns).unwrap();
    let binding = bind_orc_columns(empty_binding_request(&table, &schema, &columns)).unwrap();
    assert_eq!(binding.root_projection(), &[0, 2, 3, 4]);
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int8Array::from(vec![Some(99), None])) as ArrayRef,
        ),
        (
            "old_id",
            Arc::new(Int8Array::from(vec![-128, 127])) as ArrayRef,
        ),
        (
            "discount",
            Arc::new(Int16Array::from(vec![-32768, 32767])) as ArrayRef,
        ),
        (
            "price",
            Arc::new(Float32Array::from(vec![0.25, 0.5])) as ArrayRef,
        ),
    ])
    .unwrap();
    let result = binding.materialize(&batch, None, &split()).unwrap();
    assert_eq!(result[0].as_primitive::<Int64Type>().values(), &[-128, 127]);
    assert!(Arc::ptr_eq(&result[0], &result[2]));
    assert_eq!(result[1].as_primitive::<Int64Type>().value(0), 99);
    assert!(result[1].is_null(1));
    assert_eq!(
        result[3].as_primitive::<Int32Type>().values(),
        &[-32768, 32767]
    );
    assert_eq!(
        result[4].as_primitive::<Float64Type>().values(),
        &[0.25, 0.5]
    );
}

#[test]
fn physical_null_identity_null_mapping_and_defaults_have_distinct_sources() {
    let table = IcebergSchema::builder()
        .with_fields([
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long))
                .with_initial_default(IcebergLiteral::long(42))
                .into(),
            NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(table.clone())
        .with_spec_id(7)
        .add_partition_field("id", "id", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let known_null = IcebergStruct::from_iter([None]);
    let known_value = IcebergStruct::from_iter([Some(IcebergLiteral::long(7))]);
    let mapping: NameMapping =
        serde_json::from_str(r#"[{"names":["legacy"],"field-id":1}]"#).unwrap();
    let columns = [handle(&table, 1), handle(&table, 2)];
    let legacy = file(vec![structure(None, &[("legacy", 1)]), node(4, None)]).unwrap();
    let identified = file(vec![structure(None, &[("legacy", 1)]), node(4, Some(1))]).unwrap();
    let bind =
        |schema: &SchemaRef, identity: Option<&IcebergStruct>, mapping: Option<&NameMapping>| {
            bind_orc_columns(IcebergSchemaBindingRequest {
                table_version: Some(crate::iceberg::spec::FormatVersion::V3),
                name_mapping: mapping.cloned().map(Arc::new),
                partition_spec: identity.map(|_| &spec),
                partition_values: identity,
                ..empty_binding_request(&table, schema, &columns)
            })
            .unwrap()
        };
    let physical = bind(&identified, Some(&known_value), None);
    let batch = RecordBatch::try_from_iter([(
        "legacy",
        Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
    )])
    .unwrap();
    assert!(physical.materialize(&batch, None, &split()).unwrap()[0].is_null(0));
    let identity = bind(&legacy, Some(&known_null), Some(&mapping));
    assert!(identity.root_projection().is_empty());
    assert!(matches!(
        identity.columns()[0].source(),
        IcebergColumnSource::IdentityPartitionConstant(None)
    ));
    assert_eq!(bind(&legacy, None, Some(&mapping)).root_projection(), &[0]);
    let missing = bind(&legacy, None, None);
    assert!(missing.root_projection().is_empty());
    let result = missing
        .materialize(&rows_without_stored_lineage(2), None, &split())
        .unwrap();
    assert_eq!(result[0].as_primitive::<Int64Type>().values(), &[42, 42]);
    assert_eq!(result[1].null_count(), 2);
    let required = table_schema();
    assert_eq!(
        bind_orc_columns(empty_binding_request(
            &required,
            &legacy,
            &[handle(&required, 1)]
        ))
        .unwrap_err()
        .kind(),
        CorruptData
    );
}

#[test]
fn only_explicit_variant_markers_exempt_the_two_encoding_children() {
    let table = table_schema();
    let columns = [handle(&table, 1)];
    let variant = IcebergColumnHandle::base_column(&NestedField::optional(
        2,
        "payload",
        Type::Variant(crate::iceberg::spec::VariantType),
    ))
    .unwrap();
    assert_eq!(
        admit_orc_columns(&[variant]).unwrap_err().kind(),
        Unsupported
    );
    let sample = |marker: Option<(&str, &str)>, value_kind| {
        let mut payload = structure(Some(2), &[("metadata", 2), ("value", 3)]);
        if let Some((key, value)) = marker {
            attribute(&mut payload, key, value);
        }
        file(vec![
            structure(None, &[("payload", 1), ("id", 4)]),
            payload,
            node(8, None),
            node(value_kind, None),
            node(4, Some(1)),
        ])
    };
    for marker in [
        ("iceberg.struct-type", "VARIANT"),
        ("iceberg.variant-type", "true"),
    ] {
        let schema = sample(Some(marker), 8).unwrap();
        let binding = bind_orc_columns(empty_binding_request(&table, &schema, &columns)).unwrap();
        assert_eq!(binding.root_projection(), &[1]);
        assert_eq!(binding.coverage(), FileFieldIdCoverage::Complete);
        assert_eq!(
            bind_orc_columns(empty_binding_request(&table, &schema, &[handle(&table, 2)]))
                .unwrap_err()
                .kind(),
            Unsupported
        );
        assert_eq!(sample(Some(marker), 7).unwrap_err().kind(), CorruptData);
    }
    assert_eq!(sample(None, 8).unwrap_err().kind(), CorruptData);
    assert_eq!(
        file(vec![
            structure(None, &[("payload", 1), ("id", 4)]),
            structure(None, &[("metadata", 2), ("value", 3)]),
            node(8, Some(3)),
            node(8, Some(4)),
            node(4, Some(1))
        ])
        .unwrap_err()
        .kind(),
        CorruptData
    );
}

#[test]
fn mapping_visits_identically_shaped_ordinary_struct_members() {
    let mapping: NameMapping = serde_json::from_str(
        r#"[{"names":["payload"],"field-id":2,"fields":[
            {"names":["metadata"],"field-id":3},{"names":["value"],"field-id":4}
        ]}]"#,
    )
    .unwrap();
    for marked in [true, false] {
        let mut payload = structure(None, &[("metadata", 2), ("value", 3)]);
        if marked {
            attribute(&mut payload, "iceberg.variant-type", "true");
        }
        let schema = file(vec![
            structure(None, &[("payload", 1)]),
            payload,
            node(8, None),
            node(8, None),
        ])
        .unwrap();
        let (_, mapped) = super::super::orc::resolve(&schema, Some(&mapping)).unwrap();
        let DataType::Struct(children) = mapped.field(0).data_type() else {
            panic!("payload")
        };
        for (child, id) in children.iter().zip([3, 4]) {
            assert_eq!(
                field_id_for_arrow_field(child).unwrap(),
                (!marked).then_some(id)
            );
        }
    }
}

#[test]
fn physical_decimal_is_rejected_only_when_selected() {
    let table = IcebergSchema::builder()
        .with_fields([
            NestedField::required(1, "id", PrimitiveType::Long.into()).into(),
            NestedField::optional(
                2,
                "price",
                PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                }
                .into(),
            )
            .into(),
        ])
        .build()
        .unwrap();
    let schema = file(vec![
        structure(None, &[("id", 1), ("price", 2)]),
        node(4, Some(1)),
        OrcType {
            precision: Some(9),
            scale: Some(2),
            ..node(14, Some(2))
        },
    ])
    .unwrap();
    let binding =
        bind_orc_columns(empty_binding_request(&table, &schema, &[handle(&table, 1)])).unwrap();
    assert_eq!(binding.root_projection(), &[0]);
    let error =
        bind_orc_columns(empty_binding_request(&table, &schema, &[handle(&table, 2)])).unwrap_err();
    assert_eq!(error.kind(), Unsupported);
    assert!(
        error
            .message()
            .contains("unsupported physical Iceberg ORC column price"),
        "{error}"
    );
}

#[test]
fn selecting_a_sibling_cannot_bypass_an_unsupported_physical_child() {
    let buyer = NestedField::optional(
        2,
        "buyer",
        Type::Struct(StructType::new(vec![
            NestedField::optional(3, "code", PrimitiveType::Int.into()).into(),
        ])),
    );
    let table = IcebergSchema::builder()
        .with_fields([
            NestedField::required(1, "id", PrimitiveType::Long.into()).into(),
            buyer.into(),
        ])
        .build()
        .unwrap();
    for child in [
        OrcType {
            precision: Some(18),
            scale: Some(3),
            ..node(14, Some(4))
        },
        structure(Some(4), &[]),
    ] {
        let schema = file(vec![
            structure(None, &[("id", 1), ("buyer", 2)]),
            node(4, Some(1)),
            structure(Some(2), &[("code", 3), ("removed", 4)]),
            node(3, Some(3)),
            child,
        ])
        .unwrap();
        let buyer = handle(&table, 2);
        for column in [buyer.dereference(&[3]).unwrap(), buyer] {
            let error =
                bind_orc_columns(empty_binding_request(&table, &schema, &[column])).unwrap_err();
            assert_eq!(error.kind(), Unsupported);
            assert!(error.message().contains("removed"), "{error}");
        }
        let id =
            bind_orc_columns(empty_binding_request(&table, &schema, &[handle(&table, 1)])).unwrap();
        assert_eq!(id.root_projection(), &[0]);
    }
}

#[test]
fn duplicate_ids_and_malformed_attributes_are_data_errors() {
    let root = || structure(None, &[("id", 1)]);
    for (key, value) in [
        ("iceberg.id", "2"),
        ("iceberg.binary-type", "BINARY"),
        ("iceberg.required", "yes"),
    ] {
        let mut id = node(4, Some(1));
        attribute(&mut id, key, value);
        assert_eq!(file(vec![root(), id]).unwrap_err().kind(), CorruptData);
    }
    assert_eq!(
        file(vec![
            root(),
            structure(Some(1), &[("child", 2)]),
            node(4, Some(1))
        ])
        .unwrap_err()
        .kind(),
        CorruptData
    );
    let mut time = node(4, Some(1));
    attribute(&mut time, "iceberg.long-type", "TIME");
    let schema = file(vec![root(), time]).unwrap();
    let table = table_schema();
    assert_eq!(
        bind_orc_columns(empty_binding_request(&table, &schema, &[handle(&table, 1)]))
            .unwrap_err()
            .kind(),
        CorruptData
    );
}

#[test]
fn missing_parent_controls_the_default_of_a_dereferenced_leaf() {
    for present in [false, true] {
        let tier = NestedField::optional(2, "tier", Type::Primitive(PrimitiveType::Int))
            .with_initial_default(IcebergLiteral::int(1));
        let mut parent =
            NestedField::optional(1, "buyer", Type::Struct(StructType::new(vec![tier.into()])));
        if present {
            parent = parent
                .with_initial_default(IcebergLiteral::Struct(IcebergStruct::from_iter([None])));
        }
        let table = IcebergSchema::builder()
            .with_fields([Arc::new(parent)])
            .build()
            .unwrap();
        let buyer = handle(&table, 1);
        let tier = buyer.dereference(&[2]).unwrap();
        let columns = [tier, buyer];
        admit_orc_columns(&columns).unwrap();
        let schema = Arc::new(ArrowSchema::empty());
        for bind in [bind_orc_columns, bind_scan_columns] {
            let binding = bind(empty_binding_request(&table, &schema, &columns)).unwrap();
            for count in [0, 2] {
                let batch = RecordBatch::try_new_with_options(
                    Arc::clone(&schema),
                    vec![],
                    &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(count)),
                )
                .unwrap();
                let result = binding.materialize(&batch, None, &split()).unwrap();
                assert_eq!(result[0].len(), count);
                assert_eq!(result[1].len(), count);
                for i in 0..count {
                    assert_eq!(result[0].is_valid(i), present);
                    assert_eq!(result[1].is_valid(i), present);
                    if present {
                        assert_eq!(result[0].as_primitive::<Int32Type>().value(i), 1);
                        assert_eq!(
                            result[1]
                                .as_struct()
                                .column(0)
                                .as_primitive::<Int32Type>()
                                .value(i),
                            1
                        );
                    }
                }
            }
        }
    }
    let date = IcebergColumnHandle::base_column(&NestedField::optional(
        1,
        "date",
        Type::Primitive(PrimitiveType::Date),
    ))
    .unwrap();
    admit_orc_columns(&[date]).unwrap();
}

#[test]
fn stored_lineage_retains_the_original_reserved_id_without_using_its_name() {
    let schema = file(vec![
        structure(None, &[("_row_id", 1), ("renamed", 2)]),
        node(4, Some(1)),
        node(4, Some(ICEBERG_RESERVED_FIELD_ID_ROW_ID)),
    ])
    .unwrap();
    let table = table_schema();
    let columns = [
        metadata_handle(IcebergMetadataColumn::RowId),
        metadata_handle(IcebergMetadataColumn::LastUpdatedSequenceNumber),
    ];
    admit_orc_columns(&columns).unwrap();
    let binding = bind_orc_columns(empty_binding_request(&table, &schema, &columns)).unwrap();
    assert!(binding.requires_row_positions());
    assert_eq!(binding.root_projection(), &[1]);
    let batch = RecordBatch::try_from_iter([(
        "renamed",
        Arc::new(Int64Array::from(vec![None, Some(900)])) as ArrayRef,
    )])
    .unwrap();
    let facts = IcebergSplitFacts {
        partition_path: None,
        modified_micros: None,
        file_first_row_id: Some(1000),
        data_sequence_number: Some(5),
        ..split()
    };
    let result = binding
        .materialize(&batch, Some(&UInt64Array::from(vec![2, 3])), &facts)
        .unwrap();
    assert_eq!(result[0].as_primitive::<Int64Type>().values(), &[1002, 900]);
    assert_eq!(result[1].as_primitive::<Int64Type>().values(), &[5, 5]);
    let missing = binding.materialize(&batch, None, &split()).unwrap_err();
    assert_eq!(missing.kind(), CorruptData);
    assert!(
        missing.message().contains("no data sequence number"),
        "{missing}"
    );
    let inherited = binding
        .materialize(
            &batch,
            None,
            &IcebergSplitFacts {
                partition_path: None,
                modified_micros: None,
                data_sequence_number: Some(5),
                ..split()
            },
        )
        .unwrap();
    assert!(inherited[0].is_null(0));
    assert_eq!(inherited[0].as_primitive::<Int64Type>().value(1), 900);
    assert_eq!(inherited[1].as_primitive::<Int64Type>().values(), &[5, 5]);
}

#[test]
fn collection_field_ids_include_elements_and_both_map_sides() {
    let nested = |id| {
        file(vec![
            structure(None, &[("items", 1)]),
            OrcType {
                subtypes: vec![2],
                ..node(10, Some(1))
            },
            OrcType {
                subtypes: vec![3, 4],
                ..node(11, Some(2))
            },
            node(7, Some(3)),
            node(4, id),
        ])
    };
    let schema = nested(Some(4)).unwrap();
    let DataType::List(child) = schema.field(0).data_type() else {
        panic!("list")
    };
    let DataType::Map(entries, _) = child.data_type() else {
        panic!("map")
    };
    assert_eq!(field_id_for_arrow_field(child).unwrap(), Some(2));
    assert_eq!(field_id_for_arrow_field(entries).unwrap(), None);
    assert_eq!(nested(None).unwrap_err().kind(), CorruptData);
    assert_eq!(nested(Some(3)).unwrap_err().kind(), CorruptData);
}

#[test]
fn orc_logical_markers_and_checked_leaf_values_precede_output() {
    use super::super::orc_scalar::OrcScalar;
    use arrow::array::{BinaryArray, Decimal128Array};
    let physical = |kind, attributes: &[(&str, &str)]| {
        let mut leaf = node(kind, Some(1));
        for (key, value) in attributes {
            attribute(&mut leaf, key, value);
        }
        file(vec![structure(None, &[("v", 1)]), leaf]).unwrap()
    };
    for (kind, attributes, ty) in [
        (4, vec![], PrimitiveType::Time),
        (4, vec![("iceberg.long-type", "LONG")], PrimitiveType::Time),
        (8, vec![], PrimitiveType::Uuid),
        (
            8,
            vec![("iceberg.binary-type", "FIXED")],
            PrimitiveType::Fixed(16),
        ),
        (
            8,
            vec![("iceberg.binary-type", "FIXED"), ("iceberg.length", "15")],
            PrimitiveType::Fixed(16),
        ),
        (
            8,
            vec![("iceberg.binary-type", "BINARY")],
            PrimitiveType::Fixed(16),
        ),
        (
            8,
            vec![("iceberg.binary-type", "UUID")],
            PrimitiveType::Binary,
        ),
        (9, vec![], PrimitiveType::Timestamptz),
        (18, vec![], PrimitiveType::Timestamp),
        (9, vec![], PrimitiveType::TimestampNs),
        (
            9,
            vec![("iceberg.timestamp-unit", "MILLIS")],
            PrimitiveType::Timestamp,
        ),
        (
            18,
            vec![("iceberg.timestamp-unit", "NANOS")],
            PrimitiveType::Timestamptz,
        ),
    ] {
        let schema = physical(kind, &attributes);
        let error = OrcScalar::bind(schema.field(0), &ty).unwrap_err();
        assert_eq!(error.kind(), CorruptData, "{kind} {ty}");
        assert!(error.message().contains("field v"), "{error}");
    }
    let time = |v| Arc::new(Int64Array::from(vec![v])) as ArrayRef;
    for v in [-1, 86_400_000_000] {
        assert!(
            OrcScalar::Time
                .apply(&time(v), "clock", "v.orc", None)
                .is_err()
        );
    }
    let schema = physical(9, &[]);
    let us = OrcScalar::bind(schema.field(0), &PrimitiveType::Timestamp)
        .unwrap()
        .unwrap();
    let wide = |values: Vec<i128>| {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(38, 9)
                .unwrap(),
        ) as ArrayRef
    };
    assert!(us.apply(&wide(vec![1]), "t", "v.orc", None).is_err());
    let ns = wide(vec![10_413_792_000_123_456_000]);
    assert!(OrcScalar::Nanos.apply(&ns, "t", "v.orc", None).is_err());
    let us = us.apply(&ns, "t", "v.orc", None).unwrap();
    assert_eq!(
        us.as_primitive::<arrow::datatypes::TimestampMicrosecondType>()
            .value(0),
        10_413_792_000_123_456
    );
    let bytes = Arc::new(BinaryArray::from(vec![None, Some(&b"short"[..])])) as ArrayRef;
    assert!(
        OrcScalar::Fixed(16)
            .apply(&bytes, "u", "v.orc", None)
            .is_err()
    );
}

#[test]
fn nested_identity_slots_override_only_their_eligible_sources() {
    use arrow::array::{StructArray, TimestampMicrosecondArray};
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::TimestampMicrosecondType;
    let city = NestedField::optional(2, "city", PrimitiveType::String.into())
        .with_initial_default(IcebergLiteral::string("US"));
    let time = NestedField::optional(3, "at", PrimitiveType::Timestamp.into());
    let buyer = NestedField::optional(
        1,
        "buyer",
        Type::Struct(StructType::new(vec![city.into(), time.into()])),
    );
    let table = IcebergSchema::builder()
        .with_fields([Arc::new(buyer)])
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(table.clone())
        .with_spec_id(7)
        .add_partition_field("buyer.city", "country", Transform::Identity)
        .unwrap()
        .add_partition_field("buyer.at", "event_time", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let buyer = handle(&table, 1);
    let cols = [
        buyer.clone(),
        buyer.dereference(&[2]).unwrap(),
        buyer.dereference(&[3]).unwrap(),
    ];
    let target = annotated_read_schema(&table).unwrap();
    let DataType::Struct(children) = target.field(0).data_type() else {
        panic!()
    };
    let values = IcebergStruct::from_iter([
        Some(IcebergLiteral::string("CN")),
        Some(IcebergLiteral::timestamp(-999_999)),
    ]);
    let nulls = IcebergStruct::from_iter([None, None]);
    for has_city in [true, false] {
        let mut fields = vec![children[1].clone()];
        let mut arrays = vec![Arc::new(TimestampMicrosecondArray::from(vec![1, 1])) as ArrayRef];
        if has_city {
            fields.insert(0, children[0].clone());
            arrays.insert(0, arrow::array::new_null_array(children[0].data_type(), 2));
        }
        let array = StructArray::new(
            fields.into(),
            arrays,
            Some(NullBuffer::from(vec![true, false])),
        );
        let field = target
            .field(0)
            .clone()
            .with_data_type(array.data_type().clone());
        let file = Arc::new(ArrowSchema::new(vec![field]));
        let batch = RecordBatch::try_new(file.clone(), vec![Arc::new(array)]).unwrap();
        for (slots, city, time) in [
            (Some(&values), Some("CN"), Some(-999_999)),
            (Some(&nulls), None, None),
            (None, Some("US"), Some(1)),
        ] {
            let binding = bind_orc_columns(IcebergSchemaBindingRequest {
                partition_spec: slots.map(|_| &spec),
                partition_values: slots,
                ..empty_binding_request(&table, &file, &cols)
            })
            .unwrap();
            assert_eq!(binding.root_projection(), &[0]);
            let output = binding.materialize(&batch, None, &split()).unwrap();
            assert!(output.iter().all(|array| array.is_null(1)));
            let root = output[0].as_struct();
            for array in [&output[2], root.column(1)] {
                assert_eq!(
                    array
                        .as_primitive::<TimestampMicrosecondType>()
                        .iter()
                        .next()
                        .unwrap(),
                    time
                );
            }
            for array in [&output[1], root.column(0)] {
                let strings = arrow::compute::cast(array, &DataType::Utf8).unwrap();
                assert_eq!(
                    strings.as_string::<i32>().iter().next().unwrap(),
                    if has_city { None } else { city }
                );
            }
        }
    }
}
