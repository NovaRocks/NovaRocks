// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Observe the private declaration limits, history traversal and the control
//! error returned by the original observer during discovery.

use super::super::{MAX_DECLARATION_BYTES, MAX_FIELDS, PROPERTY, TableNominalDocument};
use crate::iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder, TableMetadata,
    TableMetadataBuilder,
};
use crate::scalar_integer_domain::CheckPoint;
use crate::table_definition::discover_columns;
use novarocks_connector_api::connector::{
    DiscoveryColumnProjection, DiscoveryTableColumnsStage, DiscoveryTableColumnsUnavailable,
    read_stack::ConnectorReadSchemaCreation,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, PureConnectorCompileError};
use novarocks_scalar_types::{CompileControlError, ValueTypeStorageLifetime};
use std::collections::HashMap;
use std::sync::Arc;

fn metadata(properties: HashMap<String, String>) -> TableMetadata {
    let schema = Schema::builder()
        .with_fields([Arc::new(NestedField::optional(
            1,
            "id",
            PrimitiveType::Int.into(),
        ))])
        .build()
        .unwrap();
    TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "memory://declaration-discovery".into(),
        FormatVersion::V3,
        properties,
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

fn declarations(count: usize) -> String {
    let fields = (1..=count)
        .map(|id| format!(r#"{{"id":{id},"domain":"tinyint"}}"#))
        .collect::<Vec<_>>()
        .join(",");
    format!(r#"{{"version":1,"fields":[{fields}]}}"#)
}

fn assert_rejected(metadata: &TableMetadata, kind: ConnectorErrorKind) {
    let original = TableNominalDocument::from_metadata(metadata).unwrap_err();
    assert_eq!(original.kind(), kind);
    for data_type in [false, true] {
        let error = discover_columns(
            metadata,
            DiscoveryColumnProjection {
                data_type,
                ..Default::default()
            },
            &mut ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut |_| Ok(()),
                &mut |_| Ok(()),
            ),
        )
        .unwrap_err();
        let PureConnectorCompileError::Connector(error) = error else {
            panic!("expected declaration rejection")
        };
        assert_eq!(
            DiscoveryTableColumnsUnavailable::stage(&error),
            Some(DiscoveryTableColumnsStage::Columns)
        );
        assert_eq!(DiscoveryTableColumnsUnavailable::restore(error), original);
    }
}

#[test]
fn declaration_limit_preserves_the_resource_error_and_earlier_control_stop() {
    let excessive = declarations(MAX_FIELDS + 1);
    assert!(excessive.len() < MAX_DECLARATION_BYTES);
    for raw in ["x".repeat(MAX_DECLARATION_BYTES + 1), excessive.clone()] {
        let metadata = metadata(HashMap::from([(PROPERTY.into(), raw)]));
        assert_rejected(&metadata, ConnectorErrorKind::ResourceExhausted);
    }

    // The first work call reserves the column list. Stop inside the next
    // Serde traversal, before checking an excessive entry or visiting IDs.
    for (raw, stop) in [(declarations(1), 2), (excessive, MAX_FIELDS)] {
        let metadata = metadata(HashMap::from([(PROPERTY.into(), raw)]));
        let mut calls = 0;
        let error = discover_columns(
            &metadata,
            DiscoveryColumnProjection::default(),
            &mut ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut |_| Ok(()),
                &mut |_| {
                    calls += 1;
                    if calls == stop {
                        Err(CompileControlError::DeadlineExceeded)
                    } else {
                        Ok(())
                    }
                },
            ),
        )
        .unwrap_err();
        assert_eq!(calls, stop);
        assert!(matches!(
            error,
            PureConnectorCompileError::Control(CompileControlError::DeadlineExceeded)
        ));
    }
}

#[test]
fn empty_document_skips_schema_validation_after_reserved_version_checks() {
    for properties in [
        HashMap::new(),
        HashMap::from([(PROPERTY.into(), declarations(0))]),
    ] {
        let metadata = metadata(properties);
        let document =
            TableNominalDocument::from_metadata_checked::<ConnectorError>(&metadata, &|point| {
                assert_eq!(point, CheckPoint::DecodeEntry);
                Ok(())
            })
            .unwrap();
        assert!(document.nominals.is_empty() && document.integers.is_empty());
    }
    let unknown = metadata(HashMap::from([(
        "novarocks.nominal-types.unknown".into(),
        declarations(0),
    )]));
    assert_rejected(&unknown, ConnectorErrorKind::CorruptData);
}

#[test]
fn historical_integer_may_be_absent_but_must_be_top_level_when_present() {
    let first = metadata(HashMap::from([(PROPERTY.into(), declarations(1))]));
    let replacement = Schema::builder()
        .with_fields([Arc::new(NestedField::optional(
            2,
            "id",
            PrimitiveType::Int.into(),
        ))])
        .build()
        .unwrap();
    let current = first
        .into_builder(None)
        .add_schema(replacement)
        .unwrap()
        .set_current_schema(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    assert_eq!(current.schemas_iter().count(), 2);
    let columns = discover_columns(
        &current,
        DiscoveryColumnProjection {
            data_type: true,
            ..Default::default()
        },
        &mut ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        ),
    )
    .unwrap();
    assert_eq!(columns.len(), 1);
    assert_eq!(
        columns[0].data_type.as_ref().unwrap().data_type(),
        &arrow::datatypes::DataType::Int32
    );

    // Membership of the original version is still checked and interruptible.
    let stop = TableNominalDocument::from_metadata_checked::<ConnectorError>(&current, &|point| {
        if point == CheckPoint::ValidationTopLevel {
            return Err(ConnectorError::observed_cancellation(
                "stop membership check",
            ));
        }
        Ok(())
    })
    .unwrap_err();
    assert_eq!(stop.kind(), ConnectorErrorKind::Cancelled);
    let mut raw = serde_json::to_value(&current).unwrap();
    let past = raw["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .position(|s| s["schema-id"] == 0)
        .unwrap();
    let mut invalid_default = raw.clone();
    invalid_default["schemas"][past]["fields"][0]["write-default"] = serde_json::json!(128);
    assert_rejected(
        &serde_json::from_value(invalid_default).unwrap(),
        ConnectorErrorKind::CorruptData,
    );
    raw["schemas"][past]["fields"] = serde_json::json!([{
        "id": 3, "required": false, "name": "root",
        "type": {"type": "struct", "fields": [
            {"id": 1, "required": false, "name": "child", "type": "int"}
        ]}
    }]);
    raw["last-column-id"] = serde_json::json!(3);
    let nested: TableMetadata = serde_json::from_value(raw).unwrap();
    assert_rejected(&nested, ConnectorErrorKind::CorruptData);
}
