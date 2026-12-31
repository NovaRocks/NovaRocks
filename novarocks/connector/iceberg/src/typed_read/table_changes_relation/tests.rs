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

use std::{collections::HashMap, sync::Arc};

use crate::iceberg::spec::{
    FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
    SortOrder, Summary, TableMetadataBuilder, Type,
};
use novarocks_connector_types::ConnectorErrorKind;

use super::*;

fn schema(name: &str) -> Schema {
    Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            name,
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .unwrap()
}

fn snapshot(id: i64, parent: Option<i64>, sequence: i64, schema_id: Option<i32>) -> Snapshot {
    let builder = Snapshot::builder()
        .with_snapshot_id(id)
        .with_parent_snapshot_id(parent)
        .with_sequence_number(sequence)
        .with_timestamp_ms(1_700_000_000_000 + sequence)
        .with_manifest_list(format!("file:///snapshots/{id}.avro"))
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        });
    match schema_id {
        Some(schema_id) => builder.with_schema_id(schema_id).build(),
        None => builder.build(),
    }
}

fn metadata(end_schema: Option<i32>) -> TableMetadata {
    TableMetadataBuilder::new(
        schema("order_id"),
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "file:///warehouse/orders".into(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .add_snapshot(snapshot(100, None, 1, Some(0)))
    .unwrap()
    .add_snapshot(snapshot(90, Some(100), 2, end_schema))
    .unwrap()
    .add_snapshot(snapshot(80, Some(100), 3, Some(0)))
    .unwrap()
    .add_snapshot(snapshot(71, None, 4, Some(0)))
    .unwrap()
    .add_snapshot(snapshot(61, Some(71), 5, Some(0)))
    .unwrap()
    .add_current_schema(schema("renamed"))
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

fn bind(
    metadata: &TableMetadata,
    start: i64,
    end: i64,
) -> Result<TableChangesFunctionHandle, ConnectorError> {
    bind_table_changes(
        &SchemaTableName::try_new("sales", "orders").unwrap(),
        metadata,
        ConnectorReadChangeWindow::new(start, end),
        None,
        || Ok(()),
    )
}

#[test]
fn table_changes_window_uses_ancestry_and_the_snapshot_schema_after_a_rename() {
    let metadata = metadata(Some(0));
    let window = bind(&metadata, 100, 90).unwrap();
    assert_eq!(
        window.parse_table_schema().unwrap().as_struct().fields()[0].name,
        "order_id"
    );
    assert_eq!(
        metadata.current_schema().as_struct().fields()[0].name,
        "renamed"
    );
    assert_eq!(window.read_identity().table_uuid(), metadata.uuid());
    assert_eq!(window.start_snapshot_id(), 100);
    assert_eq!(window.end_snapshot_id(), 90);
    validate_table_changes_observation(&metadata, window.read_identity()).unwrap();

    // A replacement starts a separate history even when the table UUID is retained.
    assert!(bind(&metadata, 71, 61).is_ok());
    for (start, end) in [
        (90, 71),
        (100, 61),
        (100, 100),
        (90, 100),
        (90, 80),
        (1, 90),
        (100, 1),
    ] {
        assert_eq!(
            bind(&metadata, start, end).unwrap_err().kind(),
            ConnectorErrorKind::InvalidRequest
        );
    }

    let identity = window.read_identity();
    for other in [
        TableChangesReadIdentity::try_new(
            uuid::Uuid::from_u128(1),
            identity.metadata_digest(),
            100,
            90,
        )
        .unwrap(),
        TableChangesReadIdentity::try_new(identity.table_uuid(), [1; 32], 100, 90).unwrap(),
    ] {
        assert_eq!(
            validate_table_changes_observation(&metadata, other)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest,
        );
    }
}

#[test]
fn table_changes_end_missing_schema_evidence_and_broken_explicit_schema_are_distinct() {
    assert_eq!(
        bind(&metadata(None), 100, 90).unwrap_err().kind(),
        ConnectorErrorKind::Unsupported,
    );
    assert_eq!(
        bind(&metadata(Some(19)), 100, 90).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData,
    );
}
