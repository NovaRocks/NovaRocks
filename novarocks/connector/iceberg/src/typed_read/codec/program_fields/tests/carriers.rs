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

//! Compare private source field identities with the public schema and the pure compiler.

use super::super::public_read_schema;
use super::{Control, public, rejected, run, schema, table};
use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
use crate::typed_read::schema_binding::annotated_read_schema;
use crate::typed_read::{IcebergColumnHandle, IcebergRuntimeRelation, IcebergTableHandle};
use arrow::datatypes::DataType;
use novarocks_connector_types::ConnectorReadPublicFacts;
use novarocks_scalar_types::ValueLogicalType;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use std::{collections::BTreeMap, sync::Arc};

#[test]
fn exact_uuid_variant_and_binary_storage_are_distinct() {
    let schema = schema(vec![
        NestedField::required(1, "u", Type::Primitive(PrimitiveType::Uuid)),
        NestedField::required(2, "v", Type::Variant(crate::iceberg::spec::VariantType)),
        NestedField::required(3, "raw", Type::Primitive(PrimitiveType::Fixed(16))),
        NestedField::required(4, "sketch", Type::Primitive(PrimitiveType::Binary)),
        NestedField::required(5, "text", Type::Primitive(PrimitiveType::String)),
    ]);
    let arrow = annotated_read_schema(&schema).unwrap();
    assert_eq!(
        arrow.fields()[1]
            .metadata()
            .get("ARROW:extension:name")
            .map(String::as_str),
        Some("arrow.parquet.variant")
    );
    assert!(
        !arrow.fields()[1]
            .metadata()
            .contains_key("ARROW:extension:metadata"),
        "the actual SDK field author preserves absent extension metadata"
    );
    let columns = (1..=5)
        .map(|id| IcebergColumnHandle::base_column_of(&schema, id).unwrap())
        .collect::<Vec<_>>();
    let relation = IcebergRuntimeRelation::Table(table(&schema, BTreeMap::new()));
    let unprojected = public(
        arrow.fields().iter().cloned().collect(),
        vec![
            ValueLogicalType::Uuid,
            ValueLogicalType::Variant,
            ValueLogicalType::Physical,
            ValueLogicalType::Physical,
            ValueLogicalType::Physical,
        ],
    );
    use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    let storage = ValueTypeStorageLifetime::pure();
    let mut request = |_| Ok(());
    let mut observe = |_| Ok(());
    let mut creation =
        ConnectorReadSchemaCreation::new(storage.clone(), &mut request, &mut observe);
    let (execution, source) = public_read_schema(
        &relation,
        &columns.iter().collect::<Vec<_>>(),
        &mut creation,
    )
    .unwrap()
    .into_typed_parts()
    .unwrap();
    assert_eq!(
        execution.binding(2).unwrap().data_type(),
        &DataType::BinaryView
    );
    assert_eq!(
        execution.binding(3).unwrap().data_type(),
        &DataType::BinaryView
    );
    assert_eq!(
        execution.binding(4).unwrap().data_type(),
        &DataType::Utf8View
    );
    assert_eq!(
        source.shape().schema().field(2).data_type(),
        &DataType::FixedSizeBinary(16)
    );
    let original = ConnectorReadPublicFacts::try_new_typed(
        unprojected.source().clone(),
        None,
        execution,
        source,
        storage,
    )
    .unwrap();
    assert_eq!(original.logical_types()[0], ValueLogicalType::Uuid);
    assert_eq!(original.logical_types()[1], ValueLogicalType::Variant);
    assert_eq!(original.logical_types()[2], ValueLogicalType::Physical);
    run(&relation, &columns, &original, &Control::default()).unwrap();
    rejected(&relation, &columns, &unprojected);
    // Same physical shape and complete value declaration cannot repair a
    // changed known source attribute. Empty is not the SDK's absent key.
    let mut variant_attrs = arrow.fields()[1].metadata().clone();
    variant_attrs.insert("ARROW:extension:metadata".to_string(), String::new());
    let mut wrong_source = arrow.fields().iter().cloned().collect::<Vec<_>>();
    wrong_source[1] = Arc::new(
        arrow.fields()[1]
            .as_ref()
            .clone()
            .with_metadata(variant_attrs),
    );
    rejected(
        &relation,
        &columns,
        &public(wrong_source, original.logical_types().to_vec()),
    );
    // Erasing the SDK's actual UUID label to Physical cannot pass merely
    // because both values occupy exactly sixteen bytes.
    let uuid_without_label = Arc::new(
        arrow.fields()[0].as_ref().clone().with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.into(), "1".into())]
                .into_iter()
                .collect::<std::collections::HashMap<String, String>>(),
        ),
    );
    rejected(
        &relation,
        &columns,
        &public(
            vec![
                uuid_without_label,
                Arc::clone(&arrow.fields()[1]),
                Arc::clone(&arrow.fields()[2]),
                Arc::clone(&arrow.fields()[3]),
                Arc::clone(&arrow.fields()[4]),
            ],
            vec![
                ValueLogicalType::Physical,
                ValueLogicalType::Variant,
                ValueLogicalType::Physical,
                ValueLogicalType::Physical,
                ValueLogicalType::Physical,
            ],
        ),
    );
    let mut logical = original.logical_types().to_vec();
    logical[4] = ValueLogicalType::Json;
    let mut json_in_place_of_text = arrow.fields().to_vec();
    json_in_place_of_text[4] = Arc::new(
        json_in_place_of_text[4]
            .as_ref()
            .clone()
            .with_data_type(DataType::LargeBinary),
    );
    rejected(&relation, &columns, &public(json_in_place_of_text, logical));
}

#[test]
fn pinned_data_rewrites_preserve_fixed_storage_and_sql_projects_binary() {
    use crate::iceberg::spec::StructType;
    use crate::typed_read::IcebergPinnedDataFileSet;
    use novarocks_scalar_types::ValueKind;
    let schema = schema(vec![NestedField::optional(
        1,
        "pair",
        Type::Struct(StructType::new(vec![
            Arc::new(NestedField::required(
                2,
                "state",
                Type::Primitive(PrimitiveType::Binary),
            )),
            Arc::new(NestedField::optional(
                3,
                "raw",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
        ])),
    )]);
    let table = table(&schema, BTreeMap::new());
    let files = ["s3://warehouse/db/events/data/file.parquet"];
    let mut wire = table.to_proto();
    wire.pinned_data_files = Some(IcebergPinnedDataFileSet::try_new(files).unwrap().to_proto());
    let query = IcebergRuntimeRelation::Table(IcebergTableHandle::from_proto(&wire).unwrap());
    wire.pinned_data_files = Some(
        IcebergPinnedDataFileSet::for_data_rewrite(files)
            .unwrap()
            .to_proto(),
    );
    let rewrite = IcebergRuntimeRelation::Table(IcebergTableHandle::from_proto(&wire).unwrap());
    let pair = IcebergColumnHandle::base_column_of(&schema, 1).unwrap();
    let state = pair.dereference(&[2]).unwrap();
    let raw = pair.dereference(&[3]).unwrap();
    let mut request = |_| Ok(());
    let mut observe = |_| Ok(());
    let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
    let mut creation =
        novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
            storage.clone(),
            &mut request,
            &mut observe,
        );
    let mut publish = |relation: &IcebergRuntimeRelation, column: &IcebergColumnHandle| {
        public_read_schema(relation, &[column], &mut creation)
    };
    let sql = IcebergRuntimeRelation::Table(table);
    for relation in [&sql, &query] {
        let projected = publish(relation, &raw).unwrap();
        assert_eq!(
            projected.schema().field(0).data_type(),
            &DataType::BinaryView
        );
        assert_eq!(
            publish(relation, &state)
                .unwrap()
                .execution_schema()
                .unwrap()
                .binding(0)
                .unwrap()
                .logical_type(),
            ValueLogicalType::Physical
        );
        let projected = publish(relation, &pair).unwrap();
        let DataType::Struct(fields) = projected.schema().field(0).data_type() else {
            panic!("expected a projected pair")
        };
        assert_eq!(fields[1].data_type(), &DataType::BinaryView);
    }

    let (execution, source) = publish(&rewrite, &pair)
        .unwrap()
        .into_typed_parts()
        .unwrap();
    let value = execution.binding(0).unwrap();
    let DataType::Struct(fields) = value.data_type() else {
        panic!("expected the stored pair");
    };
    assert_eq!(fields[0].data_type(), &DataType::Binary);
    assert_eq!(fields[1].data_type(), &DataType::FixedSizeBinary(16));
    assert!(!fields[0].is_nullable());
    assert!(fields[1].is_nullable());
    assert!(value.nullable());
    assert_eq!(
        value.value_type().child_type_at(0).unwrap().kind(),
        &ValueKind::Binary
    );
    let exact = ConnectorReadPublicFacts::try_new_typed(
        public(vec![], vec![]).source().clone(),
        None,
        execution,
        source,
        storage,
    )
    .unwrap();
    run(
        &rewrite,
        std::slice::from_ref(&pair),
        &exact,
        &Control::default(),
    )
    .unwrap();
    rejected(&query, &[pair], &exact);
}
