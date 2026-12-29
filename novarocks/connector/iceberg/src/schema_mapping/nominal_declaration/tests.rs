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

use super::*;
use crate::iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, SortOrder, TableMetadataBuilder,
};
use novarocks_connector_types::{ConnectorColumnPath, ConnectorSchemaChange};
use std::sync::Arc;

fn metadata() -> TableMetadata {
    let schema = Schema::builder()
        .with_fields(
            [
                (1, "bytes", PrimitiveType::Binary),
                (2, "text", PrimitiveType::String),
                (3, "n", PrimitiveType::Fixed(16)),
                (4, "t", PrimitiveType::Int),
                (5, "s", PrimitiveType::Int),
                (6, "plain", PrimitiveType::Binary),
            ]
            .into_iter()
            .map(|(id, name, ty)| Arc::new(NestedField::optional(id, name, ty.into()))),
        )
        .build()
        .unwrap();
    let domains = BTreeMap::from([
        (4, ScalarIntegerDomain::Int8),
        (5, ScalarIntegerDomain::Int16),
    ]);
    TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "memory://unified-domains".into(),
        FormatVersion::V3,
        HashMap::from([(PROPERTY.into(), encode(&domains).unwrap())]),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}
fn loaded(raw: serde_json::Value) -> TableMetadata {
    serde_json::from_value(raw).unwrap()
}

#[test]
fn removed_history_orphan_is_ignored_and_pruned_by_next_schema_document_write() {
    let mut raw = serde_json::to_value(metadata()).unwrap();
    raw["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .retain(|field| field["id"] != serde_json::json!(4));
    let external = loaded(raw);
    let document = from_metadata(&external).unwrap();
    assert!(!document.contains_key(&4));
    assert!(external.properties()[PROPERTY].contains("\"id\":4"));
    let prepared = crate::catalog_control::catalog_mutation::prepare_schema_updates(
        &external,
        &ConnectorSchemaChange::RenameColumn {
            path: ConnectorColumnPath {
                segments: vec!["plain".into()],
            },
            to: "ordinary".into(),
        },
    )
    .unwrap();
    let mut builder = external.into_builder(None);
    for update in prepared.updates {
        builder = update.apply(builder).unwrap();
    }
    let written = builder.build().unwrap().metadata;
    assert!(!written.properties()[PROPERTY].contains("\"id\":4"));
    assert_eq!(from_metadata(&written).unwrap().len(), 1);
}

#[test]
fn beyond_high_water_and_each_historical_storage_conflict_report_the_exact_id() {
    let metadata = metadata();
    let mut raw = serde_json::to_value(&metadata).unwrap();
    raw["properties"][PROPERTY] =
        serde_json::json!(r#"{"version":1,"fields":[{"id":7,"domain":"tinyint"}]}"#);
    let error = from_metadata(&loaded(raw)).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    assert!(error.message().contains("7") && error.message().contains("last-column-id"));
    for (id, ty) in [(4, "long"), (5, "long")] {
        let mut raw = serde_json::to_value(&metadata).unwrap();
        let mut history = raw["schemas"][0].clone();
        history["schema-id"] = serde_json::json!(10);
        history["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|field| field["id"] == serde_json::json!(id))
            .unwrap()["type"] = serde_json::json!(ty);
        raw["schemas"].as_array_mut().unwrap().push(history);
        let error = from_metadata(&loaded(raw)).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert!(
            error.message().contains(&format!("field ID {id}")),
            "{}",
            error.message()
        );
    }
}

#[test]
fn declared_smallint_modify_refuses_other_domains_before_publication() {
    use novarocks_connector_types::ConnectorDataType as D;
    let metadata = metadata();
    let change = |data_type| ConnectorSchemaChange::ModifyColumn {
        path: ConnectorColumnPath {
            segments: vec!["s".into()],
        },
        data_type,
    };
    assert!(
        crate::catalog_control::catalog_mutation::prepare_schema_updates(
            &metadata,
            &change(D::SmallInt)
        )
        .unwrap()
        .updates
        .is_empty()
    );
    for target in [D::TinyInt, D::Int, D::BigInt] {
        let error = crate::catalog_control::catalog_mutation::prepare_schema_updates(
            &metadata,
            &change(target),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert_eq!(
            error.message(),
            "Iceberg MODIFY cannot change a nominal scalar integer domain without rewriting stored values"
        );
    }
}

#[test]
fn ordinary_properties_cannot_author_any_nominal_domain() {
    let mut raw = serde_json::to_value(metadata()).unwrap();
    let properties = raw["properties"].as_object_mut().unwrap();
    properties.remove(PROPERTY);
    properties.insert(
        "novarocks.logical_type.t".into(),
        serde_json::json!("tinyint"),
    );
    properties.insert(
        "novarocks.scalar_integer_domains.v1".into(),
        serde_json::json!("ordinary invalid JSON text"),
    );
    let metadata = loaded(raw);
    let document = from_metadata(&metadata).unwrap();
    assert!(document.is_empty());
    let arrow = crate::scalar_integer_domain::sql_schema_from_document(
        metadata.current_schema(),
        &document,
    )
    .unwrap();
    assert_eq!(
        arrow.field(3).data_type(),
        &arrow::datatypes::DataType::Int32
    );
}

#[test]
fn schema_changes_clear_the_property_after_all_declared_history_is_gone() {
    let mut raw = serde_json::to_value(metadata()).unwrap();
    raw["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .retain(|field| !matches!(field["id"].as_i64(), Some(4 | 5)));
    let metadata = loaded(raw);
    assert!(from_metadata(&metadata).unwrap().is_empty());
    assert!(metadata.properties().contains_key(PROPERTY));
    let prepared = crate::catalog_control::catalog_mutation::prepare_schema_updates(
        &metadata,
        &ConnectorSchemaChange::RenameColumn {
            path: ConnectorColumnPath {
                segments: vec!["plain".into()],
            },
            to: "renamed".into(),
        },
    )
    .unwrap();
    let mut builder = metadata.into_builder(None);
    for update in prepared.updates {
        builder = update.apply(builder).unwrap();
    }
    assert!(
        !builder
            .build()
            .unwrap()
            .metadata
            .properties()
            .contains_key(PROPERTY)
    );
}

#[test]
fn assigned_ids_follow_matched_columns_in_schema_order() {
    use novarocks_connector_types::{ConnectorColumnDefinition, ConnectorDataType};
    let schema = Schema::builder()
        .with_fields([
            Arc::new(NestedField::optional(
                17,
                "first",
                PrimitiveType::Int.into(),
            )),
            Arc::new(NestedField::optional(
                9,
                "second",
                PrimitiveType::Int.into(),
            )),
        ])
        .build()
        .unwrap();
    let column = |name: &str, data_type| ConnectorColumnDefinition {
        comment: None,
        name: name.into(),
        data_type,
        nullable: true,
        default: None,
    };
    let mut columns = [
        column("FIRST", ConnectorDataType::TinyInt),
        column("second", ConnectorDataType::SmallInt),
    ];
    assert_eq!(
        from_columns(&schema, &columns).unwrap(),
        BTreeMap::from([
            (17, ScalarIntegerDomain::Int8),
            (9, ScalarIntegerDomain::Int16)
        ])
    );
    assert_eq!(
        from_columns(&schema, &columns[..1]).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData
    );
    columns.reverse();
    assert_eq!(
        from_columns(&schema, &columns).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData
    );
}

mod discovery;
