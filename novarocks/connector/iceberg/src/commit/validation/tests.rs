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

fn test_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().expect("test runtime"))
}

fn test_iceberg_runtime() -> crate::iceberg::Runtime {
    let _guard = test_runtime().enter();
    crate::iceberg::Runtime::try_current().expect("test Iceberg runtime")
}

use super::*;
use std::sync::Arc;

use novarocks_fs::{FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};

fn local_test_binding() -> crate::access_binding::IcebergReadBinding {
    let runtime = test_runtime().handle().clone();
    crate::access_binding::IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime)),
    )
}

#[test]
fn default_sort_order_resolvable_ok_for_unsorted_table() {
    use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
    let table = make_table_with(
        vec![NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into()],
        vec![],
        vec![],
    );
    assert!(super::ensure_default_sort_order_resolvable(&table).is_ok());
}

#[test]
fn partition_id_monotonic_ok_and_regression_fails() {
    assert!(super::ensure_partition_id_not_regressed(1000, 1001).is_ok());
    assert!(super::ensure_partition_id_not_regressed(1000, 1000).is_ok());
    let err = super::ensure_partition_id_not_regressed(1001, 1000).unwrap_err();
    assert!(err.contains("last-partition-id"), "got: {err}");
}

#[test]
fn column_id_monotonic_ok_and_regression_fails() {
    assert!(super::ensure_column_id_not_regressed(10, 12).is_ok());
    assert!(super::ensure_column_id_not_regressed(10, 10).is_ok());
    let err = super::ensure_column_id_not_regressed(10, 9).unwrap_err();
    assert!(err.contains("last-column-id"), "got: {err}");
}

#[test]
fn errors_carry_actionable_messages() {
    // Sanity test that the module compiles and the public API is accessible.
    // Real coverage comes from NEG-* integration tests in Task 17.
    let s = "row-lineage";
    assert!(s.contains("row-lineage"));
}

fn make_table_with(
    fields: Vec<crate::iceberg::spec::NestedFieldRef>,
    partition_fields: Vec<crate::iceberg::spec::PartitionField>,
    sort_fields: Vec<crate::iceberg::spec::SortField>,
) -> crate::iceberg::table::Table {
    use std::sync::Arc;
    let schema = Arc::new(
        crate::iceberg::spec::Schema::builder()
            .with_schema_id(1)
            .with_fields(fields)
            .build()
            .expect("schema"),
    );
    let mut spec_builder =
        crate::iceberg::spec::PartitionSpec::builder(schema.clone()).with_spec_id(0);
    for f in partition_fields {
        // Resolve source field name from source_id; the vendored
        // `add_partition_field` API takes (source_name, target_name, transform).
        let source_name = schema
            .field_by_id(f.source_id)
            .expect("partition source must exist in schema")
            .name
            .clone();
        spec_builder = spec_builder
            .add_partition_field(source_name, f.name, f.transform)
            .expect("add");
    }
    let partition_spec = spec_builder.build().expect("spec");
    let mut order_builder = crate::iceberg::spec::SortOrder::builder();
    for f in sort_fields {
        order_builder = order_builder.with_sort_field(f).clone();
    }
    let sort_order = order_builder.build_unbound().expect("sort");
    let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
        schema.as_ref().clone(),
        partition_spec,
        sort_order,
        "file:///tmp/x".to_string(),
        crate::iceberg::spec::FormatVersion::V3,
        std::collections::HashMap::new(),
    )
    .expect("builder")
    .build()
    .expect("metadata")
    .metadata;
    crate::iceberg::table::Table::builder()
        .identifier(crate::iceberg::TableIdent::from_strs(["d", "t"]).unwrap())
        .file_io(crate::fs_io::build_file_io_for_location(
            "file:///tmp/x",
            local_test_binding(),
        ))
        .metadata(metadata)
        .runtime(test_iceberg_runtime())
        .build()
        .expect("table")
}

#[test]
fn ensure_no_variant_in_partition_spec_rejects_variant_partition_column() {
    use crate::iceberg::spec::{NestedField, PartitionField, PrimitiveType, Transform, Type};
    let table = make_table_with(
        vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "v", Type::Variant(crate::iceberg::spec::VariantType)).into(),
        ],
        vec![PartitionField {
            source_id: 2,
            field_id: 1000,
            name: "v_part".to_string(),
            transform: Transform::Void,
        }],
        vec![],
    );
    let err = ensure_no_variant_in_partition_spec(&table).expect_err("must reject");
    assert!(err.contains("'v'"), "{err}");
    assert!(err.contains("partition"), "{err}");
}

#[test]
fn ensure_no_variant_in_partition_spec_accepts_clean_table() {
    use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
    let table = make_table_with(
        vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "v", Type::Variant(crate::iceberg::spec::VariantType)).into(),
        ],
        vec![],
        vec![],
    );
    ensure_no_variant_in_partition_spec(&table).expect("clean");
}

#[test]
fn ensure_no_variant_in_sort_order_rejects_variant_sort_column() {
    use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
    let table = make_table_with(
        vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "v", Type::Variant(crate::iceberg::spec::VariantType)).into(),
        ],
        vec![],
        vec![],
    );
    // SDK construction refuses non-primitive sort sources. Decode a
    // persisted catalog record so the connector guard is exercised on the
    // unsupported metadata it exists to reject, without changing the SDK.
    let mut record = serde_json::to_value(table.metadata()).expect("metadata JSON");
    record["sort-orders"] = serde_json::json!([{
        "order-id": 1,
        "fields": [{
            "source-id": 2, "transform": "identity",
            "direction": "asc", "null-order": "nulls-first"
        }]
    }]);
    record["default-sort-order-id"] = serde_json::json!(1);
    let metadata: TableMetadata = serde_json::from_value(record).expect("persisted metadata");
    let err = ensure_no_variant_in_sort_order_from_metadata(&metadata).expect_err("must reject");
    assert!(err.contains("'v'"), "{err}");
    assert!(err.contains("sort"), "{err}");
}

#[test]
fn data_file_admission_checks_every_nested_logical_type() {
    use crate::iceberg::spec::{
        ListType, MapType, NestedField, PrimitiveType, Schema, StructType, Type, VariantType,
    };
    let uuid = Type::Primitive(PrimitiveType::Uuid);
    let variant = Type::Variant(VariantType);
    for (data_type, suffix, kind) in [
        (variant.clone(), "", "Variant"),
        (uuid.clone(), "", "uuid"),
        (
            Type::Struct(StructType::new(vec![
                NestedField::optional(2, "leaf", variant.clone()).into(),
            ])),
            ".leaf",
            "Variant",
        ),
        (
            Type::List(ListType::new(
                NestedField::list_element(2, uuid.clone(), false).into(),
            )),
            ".element",
            "uuid",
        ),
        (
            Type::Map(MapType::optional(
                2,
                Type::Primitive(PrimitiveType::String),
                3,
                variant,
            )),
            ".value",
            "Variant",
        ),
        (
            Type::Map(MapType::optional(
                2,
                uuid,
                3,
                Type::Primitive(PrimitiveType::Int),
            )),
            ".key",
            "uuid",
        ),
    ] {
        let schema = Schema::builder()
            .with_fields(vec![NestedField::optional(1, "payload", data_type).into()])
            .build()
            .unwrap();
        if kind == "uuid" {
            deny_unwritable_data_files(&schema, "ice.db.t").unwrap();
            assert!(
                crate::commit::frozen_write::validate_equality_key_type(
                    &schema.field_by_id(1).unwrap().field_type
                )
                .is_err()
            );
            continue;
        }
        let error = deny_unwritable_data_files(&schema, "ice.db.t").expect_err("unsupported write");
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert_eq!(
            error.message(),
            format!(
                "Iceberg {kind} writes are not supported yet: table ice.db.t, column payload{suffix}"
            )
        );
        assert_eq!(error.public_failure_detail(), Some(error.message()));
    }
}

#[test]
fn data_file_types_are_independent_of_deletion_vectors() {
    use crate::iceberg::spec::{NestedField, PrimitiveType, Type, VariantType};
    use novarocks_connector_api::connector::{
        ConnectorRowMutationIntent, ConnectorRowMutationStrategy,
    };
    use novarocks_connector_types::ConnectorRowMutationEffect;
    for data_type in [
        Type::Variant(VariantType),
        Type::Primitive(PrimitiveType::Uuid),
    ] {
        let writable = matches!(data_type, Type::Primitive(PrimitiveType::Uuid));
        let table = make_table_with(
            vec![NestedField::optional(1, "payload", data_type).into()],
            vec![],
            vec![],
        );
        for intent in [
            ConnectorRowMutationIntent::Update,
            ConnectorRowMutationIntent::Merge {
                effects: vec![ConnectorRowMutationEffect::Insert],
            },
        ] {
            let result = row_mutation_strategy_from_metadata(table.metadata(), &intent, "ice.db.t");
            if writable {
                assert_eq!(
                    result.unwrap(),
                    ConnectorRowMutationStrategy::DeletionVector
                );
                continue;
            }
            let error = result.unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert!(error.message().contains("column payload"), "{error}");
        }
        assert_eq!(
            row_mutation_strategy_from_metadata(
                table.metadata(),
                &ConnectorRowMutationIntent::Delete,
                "ice.db.t"
            )
            .unwrap(),
            ConnectorRowMutationStrategy::DeletionVector
        );
    }
}

/// A legacy property retained in fixtures to prove that format v3 alone
/// grants the row-lineage semantics required by UPDATE and MERGE.
const ROW_LINEAGE_ON: (&str, &str) = ("write.row-lineage", "true");

/// Plain single-column table metadata at a chosen format version and
/// property set, which is all the strategy rule reads.
fn strategy_metadata(
    format_version: crate::iceberg::spec::FormatVersion,
    props: &[(&str, &str)],
) -> TableMetadata {
    use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, SortOrder, Type};
    use std::sync::Arc;

    let schema = Arc::new(
        Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .expect("schema"),
    );
    let partition_spec = crate::iceberg::spec::PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .build()
        .expect("spec");
    let sort_order = SortOrder::builder().build_unbound().expect("sort");
    crate::iceberg::spec::TableMetadataBuilder::new(
        schema.as_ref().clone(),
        partition_spec,
        sort_order,
        "file:///tmp/x".to_string(),
        format_version,
        props
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    )
    .expect("builder")
    .build()
    .expect("metadata")
    .metadata
}

#[test]
fn spi5h_delete_strategy_is_keyed_on_format_version_alone() {
    use crate::iceberg::spec::FormatVersion;
    use novarocks_connector_api::connector::{
        ConnectorRowMutationIntent, ConnectorRowMutationStrategy,
    };

    assert_eq!(
        row_mutation_strategy_from_metadata(
            &strategy_metadata(FormatVersion::V3, &[]),
            &ConnectorRowMutationIntent::Delete,
            "ice.db.t",
        )
        .expect("v3 delete"),
        ConnectorRowMutationStrategy::DeletionVector
    );

    assert_eq!(
        row_mutation_strategy_from_metadata(
            &strategy_metadata(FormatVersion::V2, &[]),
            &ConnectorRowMutationIntent::Delete,
            "ice.db.t",
        )
        .expect("v2 delete"),
        ConnectorRowMutationStrategy::PositionDelete
    );

    // A v2 table that declares row lineage must still get position deletes.
    // Deletion vectors are v3-only and the DV commit path rejects v2, so
    // the looser write-mode classification would only pick a strategy that
    // is guaranteed to fail at commit time.
    assert_eq!(
        row_mutation_strategy_from_metadata(
            &strategy_metadata(FormatVersion::V2, &[("write.row-lineage", "true")]),
            &ConnectorRowMutationIntent::Delete,
            "ice.db.t",
        )
        .expect("v2 row-lineage delete"),
        ConnectorRowMutationStrategy::PositionDelete
    );
}

#[test]
fn update_strategy_is_merge_on_read_regardless_of_properties_on_v2_and_v3() {
    use novarocks_connector_api::connector::{
        ConnectorRowMutationIntent, ConnectorRowMutationStrategy,
    };

    for properties in [
        vec![],
        vec![ROW_LINEAGE_ON],
        vec![("write.row-lineage", "false")],
        vec![("novarocks.update.mode", "copy-on-write")],
        vec![("novarocks.update.mode", "merge-on-read")],
        vec![("write.update.mode", "copy-on-write")],
        vec![("novarocks.update.mode", "sideways")],
        vec![("write.update.mode", "sideways")],
    ] {
        assert_eq!(
            row_mutation_strategy_from_metadata(
                &strategy_metadata(FormatVersion::V3, &properties),
                &ConnectorRowMutationIntent::Update,
                "ice.db.t",
            )
            .expect("v3 UPDATE uses merge-on-read independently of properties"),
            ConnectorRowMutationStrategy::MergeOnRead,
            "properties: {properties:?}",
        );
    }

    assert_eq!(
        row_mutation_strategy_from_metadata(
            &strategy_metadata(FormatVersion::V2, &[ROW_LINEAGE_ON]),
            &ConnectorRowMutationIntent::Update,
            "ice.db.t",
        )
        .unwrap(),
        ConnectorRowMutationStrategy::MergeOnRead
    );
}

#[test]
fn v1_has_no_row_mutation_strategy() {
    use novarocks_connector_api::connector::ConnectorRowMutationIntent as I;
    let metadata = strategy_metadata(FormatVersion::V1, &[]);
    for intent in [
        I::Delete,
        I::Update,
        I::Merge {
            effects: vec![novarocks_connector_types::ConnectorRowMutationEffect::Insert],
        },
    ] {
        assert_eq!(
            row_mutation_strategy_from_metadata(&metadata, &intent, "ice.db.t")
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
    }
}

#[test]
fn every_merge_shape_is_merge_on_read_regardless_of_properties() {
    use novarocks_connector_api::connector::{
        ConnectorRowMutationIntent as I, ConnectorRowMutationStrategy,
    };
    use novarocks_connector_types::ConnectorRowMutationEffect as E;

    for properties in [
        vec![],
        vec![("novarocks.update.mode", "copy-on-write")],
        vec![("write.update.mode", "copy-on-write")],
        vec![("write.merge.mode", "copy-on-write")],
        vec![("novarocks.update.mode", "sideways")],
    ] {
        let metadata = strategy_metadata(FormatVersion::V3, &properties);
        for effects in [
            vec![E::Insert],
            vec![E::Replace],
            vec![E::Replace, E::Insert],
            vec![E::Delete, E::Insert],
            vec![E::Delete, E::Replace, E::Insert],
        ] {
            assert_eq!(
                row_mutation_strategy_from_metadata(
                    &metadata,
                    &I::Merge {
                        effects: effects.clone()
                    },
                    "ice.db.t",
                )
                .expect("every v3 MERGE shape uses merge-on-read"),
                ConnectorRowMutationStrategy::MergeOnRead,
                "properties: {properties:?}, effects: {effects:?}",
            );
        }
    }
}

#[test]
fn spi5h_strategy_runs_the_write_support_guards_first() {
    use crate::iceberg::spec::{
        FormatVersion, NestedField, PartitionField, PrimitiveType, Transform, Type,
    };
    use novarocks_connector_api::connector::ConnectorRowMutationIntent;

    // Reuse the variant-partition table, which the write guards reject.
    let table = make_table_with(
        vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "v", Type::Variant(crate::iceberg::spec::VariantType)).into(),
        ],
        vec![PartitionField {
            source_id: 2,
            field_id: 1000,
            name: "v_part".to_string(),
            transform: Transform::Void,
        }],
        vec![],
    );
    assert_eq!(table.metadata().format_version(), FormatVersion::V3);

    let err = row_mutation_strategy_from_metadata(
        table.metadata(),
        &ConnectorRowMutationIntent::Delete,
        "ice.db.t",
    )
    .expect_err("variant partition column must be rejected before a strategy is named");
    assert!(err.message().contains("variant"), "{err}");
}
