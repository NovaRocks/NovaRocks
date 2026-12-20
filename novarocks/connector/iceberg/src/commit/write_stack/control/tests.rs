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

//! Verify frozen write statistics bindings before the private writer is published.

use super::resolve_statistics_field_with_declaration;
use super::statistics_contract_tests::{resolve_statistics_field, schema};
use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
use arrow::datatypes::{DataType, Field};
use std::sync::Arc;

#[test]
fn statistics_canonical_bytes_preserve_storage_identity_and_reject_forged_width() {
    use novarocks_connector_types::ConnectorWriteFieldRequest;
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    let iceberg = schema(vec![Arc::new(NestedField::required(
        31,
        "payload",
        Type::Primitive(PrimitiveType::Fixed(4)),
    ))]);
    let input = FunctionValueType::new(DataType::Binary, false);
    let storage = FunctionValueType::new(DataType::FixedSizeBinary(4), false);
    let field = Field::new("payload", DataType::Binary, false);
    let declaration = ConnectorWriteFieldRequest::try_new_typed(field.clone(), input.clone())
        .unwrap()
        .with_storage_type(storage.clone())
        .unwrap();
    let (id, actual) = resolve_statistics_field_with_declaration(
        &iceberg,
        &field,
        false,
        &input,
        Some(&storage),
        &declaration,
    )
    .unwrap()
    .unwrap();
    assert_eq!(id, 31);
    assert_eq!(actual, input);
    assert_eq!(actual.logical_type(), ValueLogicalType::Physical);
    for forged in [
        None,
        Some(FunctionValueType::new(DataType::FixedSizeBinary(8), false)),
    ] {
        assert!(
            resolve_statistics_field_with_declaration(
                &iceberg,
                &field,
                false,
                &input,
                forged.as_ref(),
                &declaration,
            )
            .is_err()
        );
    }
    let nominal =
        FunctionValueType::try_with_logical_type(DataType::Binary, false, ValueLogicalType::Object)
            .unwrap();
    assert!(
        resolve_statistics_field_with_declaration(
            &iceberg,
            &field,
            false,
            &nominal,
            Some(&storage),
            &declaration,
        )
        .is_err()
    );
}

#[test]
fn write_statistics_keeps_frozen_domains_independently_of_source_tags() {
    let iceberg = schema(vec![
        Arc::new(NestedField::optional(
            1,
            "tiny",
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::optional(
            2,
            "small",
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::optional(
            3,
            "n",
            Type::Primitive(PrimitiveType::Fixed(16)),
        )),
        Arc::new(NestedField::optional(
            4,
            "raw",
            Type::Primitive(PrimitiveType::Binary),
        )),
    ]);
    let properties = [(
        crate::schema_mapping::nominal_declaration::PROPERTY.into(),
        r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"},{"id":2,"domain":"smallint"}]}"#
            .into(),
    )]
    .into();
    let arrow = crate::scalar_integer_domain::sql_schema(&iceberg, &properties).unwrap();
    use novarocks_scalar_types::{NR_LOGICAL_TYPE_KEY, ValueLogicalType};
    for (ordinal, logical) in [
        ValueLogicalType::Physical,
        ValueLogicalType::Physical,
        ValueLogicalType::Physical,
        ValueLogicalType::Physical,
    ]
    .into_iter()
    .enumerate()
    {
        let field = arrow.field(ordinal);
        let frozen = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            field.data_type().clone(),
            true,
            logical,
        )
        .unwrap();
        let (field_id, actual) = resolve_statistics_field(&iceberg, &arrow, field, false, &frozen)
            .unwrap()
            .unwrap();
        assert_eq!(field_id, ordinal as i32 + 1);
        assert_eq!(actual.logical_type(), logical);
        let wrong_tag = "uuid";
        let forged =
            field
                .clone()
                .with_metadata(std::collections::HashMap::<String, String>::from([(
                    NR_LOGICAL_TYPE_KEY.into(),
                    wrong_tag.into(),
                )]));
        let (_, actual) = resolve_statistics_field(&iceberg, &arrow, &forged, false, &frozen)
            .unwrap()
            .unwrap();
        assert_eq!(actual, frozen);
        assert_eq!(forged.metadata()[NR_LOGICAL_TYPE_KEY], wrong_tag);
    }
}
