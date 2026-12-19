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

//! Check the private discovery projection, error stage and storage requests
//! before the caller exposes any row or erases the compile-control channel.

use super::super::discover_columns;
use crate::iceberg::spec::{
    FormatVersion, Literal, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
    TableMetadata, TableMetadataBuilder,
};
use crate::schema_mapping::nominal_declaration::PROPERTY;
use arrow::datatypes::DataType;
use novarocks_connector_api::connector::{
    DiscoveryColumnProjection, DiscoveryTableColumnsStage, DiscoveryTableColumnsUnavailable,
    read_stack::ConnectorReadSchemaCreation,
};
use novarocks_connector_types::{ConnectorErrorKind, PureConnectorCompileError};
use novarocks_scalar_types::{CompileControlError, ValueTypeStorageLifetime};
use std::collections::HashMap;
use std::sync::Arc;

fn metadata(last: NestedField) -> TableMetadata {
    let id = NestedField::required(1, "id", PrimitiveType::Int.into())
        .with_write_default(Literal::int(7))
        .with_doc("key");
    let schema = Schema::builder()
        .with_fields([Arc::new(id), Arc::new(last)])
        .build()
        .unwrap();
    TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "memory://project-columns".into(),
        FormatVersion::V3,
        HashMap::from([(
            PROPERTY.into(),
            r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"}]}"#.into(),
        )]),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

#[test]
fn invalid_last_field_rejects_the_whole_definition_for_every_projection() {
    for (field, kind) in [
        (
            NestedField::optional(2, "bad", PrimitiveType::Fixed(i32::MAX as u64 + 1).into()),
            ConnectorErrorKind::InvalidRequest,
        ),
        (
            NestedField::optional(2, "bad", PrimitiveType::Fixed(2).into())
                .with_write_default(Literal::fixed([1])),
            ConnectorErrorKind::CorruptData,
        ),
        (
            NestedField::optional(2, "bad", PrimitiveType::Int.into())
                .with_write_default(Literal::string("not an integer")),
            ConnectorErrorKind::CorruptData,
        ),
        (
            NestedField::optional(2, "bad", PrimitiveType::Date.into())
                .with_write_default(Literal::int(i32::MAX)),
            ConnectorErrorKind::CorruptData,
        ),
    ] {
        let metadata = metadata(field);
        for data_type in [false, true] {
            for default_expression in [false, true] {
                let error = discover_columns(
                    &metadata,
                    DiscoveryColumnProjection {
                        data_type,
                        default_expression,
                        comment: false,
                    },
                    &mut ConnectorReadSchemaCreation::new(
                        ValueTypeStorageLifetime::pure(),
                        &mut |_| Ok(()),
                        &mut |_| Ok(()),
                    ),
                )
                .unwrap_err();
                let PureConnectorCompileError::Connector(error) = error else {
                    panic!("expected a definition failure")
                };
                assert_eq!(
                    DiscoveryTableColumnsUnavailable::stage(&error),
                    Some(DiscoveryTableColumnsStage::Columns)
                );
                assert_eq!(
                    DiscoveryTableColumnsUnavailable::restore(error).kind(),
                    kind
                );
            }
        }
    }
}

#[test]
fn optional_expression_only_changes_the_requested_attribute_and_its_allocations() {
    for (ty, value, expected) in [
        (PrimitiveType::String, Literal::string("it's"), "'it''s'"),
        (
            PrimitiveType::Binary,
            Literal::binary([0, 0xab, 0xff]),
            "X'00ABFF'",
        ),
        (
            PrimitiveType::Fixed(2),
            Literal::fixed([0, 0x11]),
            "X'0011'",
        ),
        (
            PrimitiveType::Timestamptz,
            Literal::long(0),
            "TIMESTAMP '1970-01-01 00:00:00.000000 UTC'",
        ),
    ] {
        let field = NestedField::optional(2, "value", ty.into());
        let with = metadata(field.clone().with_write_default(value));
        let without = metadata(field);
        for data_type in [false, true] {
            for default_expression in [false, true] {
                let observe = |metadata: &TableMetadata| {
                    let mut requests = Vec::new();
                    let columns = discover_columns(
                        metadata,
                        DiscoveryColumnProjection {
                            data_type,
                            default_expression,
                            comment: true,
                        },
                        &mut ConnectorReadSchemaCreation::new(
                            ValueTypeStorageLifetime::pure(),
                            &mut |layout| {
                                requests.push(layout);
                                Ok(())
                            },
                            &mut |_| Ok(()),
                        ),
                    )
                    .unwrap();
                    let [id, value] = columns.as_slice() else {
                        panic!("expected two columns")
                    };
                    assert_eq!((id.name.as_ref(), value.name.as_ref()), ("id", "value"));
                    assert!(!id.nullable && value.nullable);
                    assert_eq!(id.comment.as_deref(), Some("key"));
                    assert_eq!(
                        id.data_type.as_ref().map(|ty| ty.data_type()),
                        data_type.then_some(&DataType::Int8)
                    );
                    assert_eq!(value.data_type.is_some(), data_type);
                    assert_eq!(
                        id.default_expression.as_deref(),
                        default_expression.then_some("7")
                    );
                    (requests, value.default_expression.clone())
                };
                let (baseline, none) = observe(&without);
                assert!(none.is_none());
                let (requests, expression) = observe(&with);
                assert_eq!(
                    expression.as_deref(),
                    default_expression.then_some(expected)
                );
                if !default_expression {
                    assert_eq!(requests, baseline);
                }
            }
        }
    }
}

#[test]
fn storage_refusal_remains_a_control_failure_on_a_valid_definition() {
    let metadata = metadata(NestedField::optional(2, "value", PrimitiveType::Int.into()));
    let mut refused = false;
    let error = discover_columns(
        &metadata,
        DiscoveryColumnProjection::default(),
        &mut ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut |layout| {
                assert!(layout.size() > 0);
                refused = true;
                Err(CompileControlError::ResourceExhausted)
            },
            &mut |_| Ok(()),
        ),
    )
    .unwrap_err();
    assert!(refused);
    assert!(matches!(
        error,
        PureConnectorCompileError::Control(CompileControlError::ResourceExhausted)
    ));
}
