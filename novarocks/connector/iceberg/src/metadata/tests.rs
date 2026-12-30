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

use super::plan_splits_pruning_tests::{connector, context, footer_port, original_capture_request};
use super::*;
use crate::iceberg::spec::{
    FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
    SnapshotReference, SnapshotRetention, SortOrder, Summary, TableMetadataBuilder, Type,
};

mod discovery;

fn legacy_properties(hidden: &str, key: &str) -> HashMap<String, String> {
    HashMap::from([
        ("novarocks.mv.hidden-columns".into(), hidden.into()),
        ("novarocks.mv.apply-key.column".into(), key.into()),
        (
            "novarocks.mv.apply-key.source".into(),
            "base._row_id".into(),
        ),
        ("novarocks.mv.apply-key.field-id".into(), "2".into()),
    ])
}

#[test]
fn table_definition_metadata_discovery_reads_requested_facts_from_one_observation() {
    for properties in [HashMap::new(), legacy_properties("__hidden", "label")] {
        assert_discovered_columns(properties);
    }
}

fn assert_discovered_columns(properties: HashMap<String, String>) {
    use crate::catalog::{
        CatalogNamespaceName, catalog_request::CatalogPublicationRequest, error::CatalogOutcome,
    };
    use crate::iceberg::spec::Literal;
    use novarocks_connector_api::connector::{
        ConnectorMetadataCpuPort, DiscoveryColumnProjection, DiscoveryProjection,
        DiscoveryRelationKind,
    };
    use std::sync::atomic::Ordering;

    let (executor, warehouse, metadata) = connector();
    executor.block_on(async {
        let namespace = CatalogNamespaceName::new("discovery");
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                        .with_doc("key"),
                ),
                Arc::new(
                    NestedField::optional(2, "label", Type::Primitive(PrimitiveType::String))
                        .with_write_default(Literal::string("é'té")),
                ),
                Arc::new(NestedField::optional(
                    3,
                    "__hidden",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .build()
            .unwrap();
        for request in [
            CatalogPublicationRequest::CreateNamespace {
                namespace: namespace.clone(),
                properties: HashMap::new(),
                no_op_if_exists: false,
            },
            CatalogPublicationRequest::CreateTable {
                namespace,
                creation: crate::iceberg::TableCreation::builder()
                    .name("t".into())
                    .schema(schema)
                    .format_version(FormatVersion::V3)
                    .properties(properties)
                    .build(),
                no_op_if_exists: false,
            },
        ] {
            let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
                &metadata.runtime,
                metadata.incarnation,
                request,
            )
            .await;
            assert!(
                matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
                "{outcome:?}"
            );
        }

        let request = ConnectorTableRequest {
            table: original_capture_request(&metadata, "discovery").table,
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context(),
        };
        let (_release, port) = footer_port(&metadata);
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = port.clone();
        let requests = || {
            warehouse
                .requests_to("GET", "/v1/namespaces/discovery/tables/t")
                .len()
        };
        let start = requests();
        let observation = metadata
            .discover_table_async(
                request.clone(),
                DiscoveryProjection {
                    columns: Some(DiscoveryColumnProjection {
                        data_type: true,
                        comment: true,
                        default_expression: true,
                    }),
                    view_definition: false,
                },
                cpu,
            )
            .await
            .unwrap();

        let typed = requests() - start;
        assert_eq!(typed, 1);
        assert_eq!(observation.kind, DiscoveryRelationKind::Table);
        assert_eq!(observation.identity, request.table);
        assert!(observation.version.is_some());
        assert_eq!(observation.columns.len(), 3);
        let key = &observation.columns[0];
        assert_eq!(key.name.as_ref(), "id");
        assert_eq!(key.comment.as_deref(), Some("key"));
        assert!(!key.nullable);
        assert_eq!(
            key.data_type.as_ref().unwrap().data_type(),
            &arrow::datatypes::DataType::Int64
        );
        let label = &observation.columns[1];
        assert_eq!(label.name.as_ref(), "label");
        assert!(label.nullable);
        assert_eq!(
            label.data_type.as_ref().unwrap().data_type(),
            &arrow::datatypes::DataType::Utf8
        );
        let ordinary = &observation.columns[2];
        assert_eq!(ordinary.name.as_ref(), "__hidden");
        assert!(ordinary.nullable);
        assert_eq!(
            ordinary.data_type.as_ref().unwrap().data_type(),
            &arrow::datatypes::DataType::Int64
        );
        assert!(ordinary.default_expression.is_none());
        assert_eq!(label.default_expression.as_deref(), Some("'é''té'"));
        assert_eq!(port.calls.load(Ordering::SeqCst), 1);

        let (_release, port) = footer_port(&metadata);
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = port;
        let start = requests();
        let names_only = metadata
            .discover_table_async(
                request.clone(),
                DiscoveryProjection {
                    columns: Some(DiscoveryColumnProjection::default()),
                    view_definition: false,
                },
                cpu,
            )
            .await
            .unwrap();
        let names = requests() - start;
        assert_eq!(names, typed);
        assert_eq!(names_only.version, observation.version);
        assert_eq!(
            names_only
                .columns
                .iter()
                .map(|c| c.name.as_ref())
                .collect::<Vec<_>>(),
            ["id", "label", "__hidden"]
        );
        assert!(names_only.columns.iter().all(|column| {
            column.data_type.is_none()
                && column.comment.is_none()
                && column.default_expression.is_none()
        }));

        let (_release, port) = footer_port(&metadata);
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = port.clone();
        let mut missing = request;
        missing.table.table = "absent".into();
        let error = metadata
            .discover_table_async(missing, DiscoveryProjection::default(), cpu)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
        assert_eq!(port.calls.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn snapshot_metadata_projects_to_schema_without_current_partition_membership() {
    for initial_version in [FormatVersion::V3, FormatVersion::V2] {
        assert_snapshot_metadata_projects_to_schema_without_current_partition_membership(
            initial_version,
        );
    }
}

fn assert_snapshot_metadata_projects_to_schema_without_current_partition_membership(
    initial_version: FormatVersion,
) {
    use crate::iceberg::spec::{Literal, Transform};
    use novarocks_connector_types::ConnectorColumnDefault;

    let (_executor, _warehouse, connector) = connector();
    let label = |write_default: &str| {
        let field = NestedField::optional(2, "label", Type::Primitive(PrimitiveType::String))
            .with_write_default(Literal::string(write_default));
        if initial_version == FormatVersion::V3 {
            field.with_initial_default(Literal::string("old-read"))
        } else {
            field
        }
    };
    let old_schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(label("old-write")),
        ])
        .build()
        .unwrap();
    let base = TableMetadataBuilder::new(
        old_schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "file:///to-metadata".to_string(),
        initial_version,
        legacy_properties("id", "label")
            .into_iter()
            .chain([
                ("write.row-lineage".to_string(), "false".to_string()),
                ("unique_constraints".to_string(), "id".to_string()),
                (
                    "foreign_key_constraints".to_string(),
                    "(id) REFERENCES db.parent(id)".to_string(),
                ),
            ])
            .collect(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let old_schema_id = base.current_schema_id();
    let snapshot_base_ms = base.last_updated_ms();
    let snapshot = |id, parent, schema_id| {
        let builder = Snapshot::builder()
            .with_snapshot_id(id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(id)
            .with_timestamp_ms(snapshot_base_ms + id)
            .with_manifest_list(format!("file:///to-metadata/snap-{id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(schema_id);
        if initial_version == FormatVersion::V3 || parent.is_some() {
            builder.with_row_range(0, 0).build()
        } else {
            builder.build()
        }
    };
    let base = base
        .into_builder(None)
        .add_snapshot(snapshot(101, None, old_schema_id))
        .unwrap()
        .set_ref(
            "main",
            SnapshotReference::new(101, SnapshotRetention::branch(None, None, None)),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let current_schema = Schema::builder()
        .with_schema_id(old_schema_id + 1)
        .with_fields(vec![
            Arc::new(NestedField::optional(
                3,
                "future",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(label("new-write")),
            Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
        ])
        .build()
        .unwrap();
    let future_spec = PartitionSpec::builder(Arc::new(current_schema.clone()))
        .add_partition_field("future", "future_partition", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let evolved = base
        .into_builder(None)
        .upgrade_format_version(FormatVersion::V3)
        .unwrap()
        .add_current_schema(current_schema)
        .unwrap()
        .add_partition_spec(future_spec.into_unbound())
        .unwrap()
        .set_default_partition_spec(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let current_schema_id = evolved.current_schema_id();
    let evolved = evolved
        .into_builder(None)
        .add_snapshot(snapshot(102, Some(101), current_schema_id))
        .unwrap()
        .set_ref(
            "main",
            SnapshotReference::new(102, SnapshotRetention::branch(None, None, None)),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    assert_ne!(old_schema_id, evolved.current_schema_id());
    assert_eq!(evolved.default_partition_spec().fields()[0].source_id, 3);
    let uuid = evolved.uuid().to_string();
    let io = crate::fs_io::build_file_io_for_location(
        evolved.location(),
        connector.runtime.resources().planning_binding().clone(),
    );
    let table = crate::iceberg::table::Table::builder()
        .identifier(crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap())
        .metadata(Arc::new(evolved))
        .file_io(io)
        .runtime(
            connector
                .runtime
                .resources()
                .catalog_runtime()
                .iceberg_runtime()
                .clone(),
        )
        .build()
        .unwrap();
    let physical = crate::loaded_table::IcebergPhysicalTable::new(table);
    let request = ConnectorTableRequest {
        table: ConnectorTableIdentity {
            catalog_name: connector.descriptor.catalog_name.clone(),
            namespace: Arc::from("db"),
            table: Arc::from("t"),
        },
        resolution: ConnectorTableResolution::StrictBaseTable,
        context: context(),
    };
    let build = |resolution| {
        let mut request = request.clone();
        request.resolution = resolution;
        with_pure_schema_creation(&request.context, |creation| {
            connector
                .create_table_from_observation(
                    IcebergPreparedTableFacts {
                        request: request.clone(),
                        loaded: physical.clone(),
                        table_name: "t".to_string(),
                        metadata_table_type: None,
                        snapshots: crate::catalog::SnapshotLoading::All,
                        incarnation: connector.incarnation,
                        generation_owner: Arc::clone(&connector.generation_owner),
                    },
                    creation,
                )
                .map_err(metadata_creation_error)
        })
        .unwrap()
    };
    let to = build(ConnectorTableResolution::HistoricalSnapshot(101));
    let current = build(ConnectorTableResolution::StrictBaseTable);
    let owner = LocalConnectorBindingKey {
        catalog_name: connector.descriptor.catalog_name.clone(),
        incarnation: connector.incarnation,
    };
    let inspect_source = |metadata: &ConnectorTableMetadata| {
        crate::storage_inspector::source_schema_observation(
            physical.table.metadata(),
            metadata,
            &owner,
            &request.context,
        )
    };
    let selected_source = inspect_source(&to).unwrap();
    let current_source = inspect_source(&current).unwrap();
    assert_eq!(
        selected_source
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "label"]
    );
    assert_eq!(
        current_source
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["future", "label", "id"]
    );
    assert_eq!(selected_source.schema_version, to.version.clone().unwrap());
    assert_eq!(
        current_source.schema_version,
        current.version.clone().unwrap()
    );
    assert_eq!(selected_source.format_version, FormatVersion::V3);
    assert_eq!(selected_source.selected_snapshot_id, Some(101));
    assert_eq!(
        selected_source.selected_snapshot_has_row_range,
        initial_version == FormatVersion::V3
    );
    assert_eq!(current_source.selected_snapshot_id, Some(102));
    assert!(current_source.selected_snapshot_has_row_range);
    assert_eq!(selected_source.object_id, current_source.object_id);
    // The default Current spec uses future field 3, absent from To. Source
    // inspection must not call the target partition-author under To schema.
    assert_eq!(
        physical.table.metadata().default_partition_spec().fields()[0].source_id,
        3
    );
    let mut wrong_version = to.clone();
    wrong_version.version = Some(Bytes::copy_from_slice(&(old_schema_id + 19).to_le_bytes()));
    assert_eq!(
        inspect_source(&wrong_version).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData
    );
    let original_marker = to.source_read_facts().unwrap()
        .value::<crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts>(connector.descriptor.catalog_name.as_str()).unwrap();
    assert!(matches!(
        original_marker.projection,
        TableMetadataProjection::SnapshotTo(101)
    ));
    let foreign = to.clone().with_source_read_facts(novarocks_connector_api::connector::ConnectorProcessLocalPayload::new(
        LocalConnectorBindingKey {
            catalog_name: connector.descriptor.catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([0x79;16]),
        },
        Arc::new(crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts {
            access: Arc::clone(&original_marker.access), snapshots: original_marker.snapshots,
            projection: original_marker.projection,
        }),
    ));
    assert_eq!(
        inspect_source(&foreign).unwrap_err().kind(),
        ConnectorErrorKind::InvalidRequest
    );
    for missing_field in [false, true] {
        let mut frame = serde_json::to_value(physical.table.metadata()).unwrap();
        let selected_schema = frame["schemas"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|schema| schema["schema-id"].as_i64() == Some(i64::from(old_schema_id)))
            .unwrap();
        if missing_field {
            selected_schema["fields"]
                .as_array_mut()
                .unwrap()
                .retain(|field| field["id"] != serde_json::json!(2));
        } else {
            selected_schema["fields"][0]["type"] = serde_json::json!("string");
        }
        let altered: crate::iceberg::spec::TableMetadata = serde_json::from_value(frame).unwrap();
        let changed_table = crate::iceberg::table::Table::builder()
            .identifier(physical.table.identifier().clone())
            .metadata(Arc::new(altered.clone()))
            .file_io(physical.table.file_io().clone())
            .runtime(
                connector
                    .runtime
                    .resources()
                    .catalog_runtime()
                    .iceberg_runtime()
                    .clone(),
            )
            .build()
            .unwrap();
        let malformed = to.clone().with_source_read_facts(novarocks_connector_api::connector::ConnectorProcessLocalPayload::new(
            owner.clone(), Arc::new(crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts {
                access: Arc::new(crate::loaded_table::IcebergAttemptTableAccess::freeze(crate::loaded_table::IcebergPhysicalTable::new(changed_table))),
                snapshots: original_marker.snapshots, projection: original_marker.projection,
            }),
        ));
        // Model the same decoded frozen frame and private marker disagreeing
        // with the already-admitted typed schema. Same schema ID is not proof.
        assert_eq!(
            crate::storage_inspector::source_schema_observation(
                &altered,
                &malformed,
                &owner,
                &request.context,
            )
            .unwrap_err()
            .kind(),
            ConnectorErrorKind::CorruptData
        );
    }
    let names = |metadata: &ConnectorTableMetadata| {
        metadata
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    };
    // Format belongs to the table even when the selected snapshot predates
    // v3: lineage columns remain visible and nullable in the read schema.
    assert_eq!(
        names(&to),
        [
            "id",
            "label",
            "_file",
            "_pos",
            "_row_id",
            "_last_updated_sequence_number",
            "$path",
            "$partition",
            "$file_modified_time",
            "$row_id",
            "$last_updated_sequence_number",
            "_spec_id",
            "_partition"
        ]
    );
    assert_eq!(
        names(&current),
        [
            "future",
            "label",
            "id",
            "_file",
            "_pos",
            "_row_id",
            "_last_updated_sequence_number",
            "$path",
            "$partition",
            "$file_modified_time",
            "$row_id",
            "$last_updated_sequence_number",
            "_spec_id",
            "_partition"
        ]
    );
    for (metadata, ids) in [(&to, &["1", "2"][..]), (&current, &["3", "2", "1"][..])] {
        for (ordinal, id) in ids.iter().enumerate() {
            let field = metadata.schema().field(ordinal);
            assert_eq!(
                field.metadata()[parquet::arrow::PARQUET_FIELD_ID_META_KEY],
                *id
            );
            assert!(field.is_nullable());
            let fact = &metadata.planning_facts.column_facts()[ordinal];
            assert_eq!(fact.field_ordinal() as usize, ordinal);
            assert_eq!(
                fact.visibility(),
                novarocks_connector_types::ConnectorTableColumnVisibility::Sql
            );
        }
        for name in [
            "_row_id",
            "_last_updated_sequence_number",
            "$row_id",
            "$last_updated_sequence_number",
        ] {
            assert!(
                metadata
                    .schema()
                    .field_with_name(name)
                    .unwrap()
                    .is_nullable()
            );
        }
        let spec = metadata.schema().field_with_name("_spec_id").unwrap();
        assert_eq!(spec.data_type(), &arrow::datatypes::DataType::Int32);
        assert!(!spec.is_nullable());
        let partition = metadata.schema().field_with_name("_partition").unwrap();
        assert!(partition.is_nullable());
        let arrow::datatypes::DataType::Struct(fields) = partition.data_type() else {
            panic!("expected a mutation partition struct");
        };
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].name(), "future_partition");
        assert_eq!(fields[0].data_type(), &arrow::datatypes::DataType::Int32);
        assert!(fields[0].is_nullable());
    }
    assert_eq!(
        to.execution_schema()
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        [
            "id",
            "label",
            "_file",
            "_pos",
            "_row_id",
            "_last_updated_sequence_number",
            "$path",
            "$partition",
            "$file_modified_time",
            "$row_id",
            "$last_updated_sequence_number",
            "_spec_id",
            "_partition"
        ]
    );
    assert_eq!(to.planning_facts.column_facts().len(), 13);
    assert_eq!(
        to.planning_facts
            .column_facts()
            .iter()
            .map(|f| f.field_ordinal())
            .collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
    );
    assert_eq!(to.planning_facts.column_facts()[1].write_default(), None);
    assert_eq!(
        current.planning_facts.column_facts()[1].write_default(),
        Some(&ConnectorColumnDefault::String(Arc::from("new-write")))
    );
    let initial = crate::default_value::ICEBERG_INITIAL_DEFAULT_META_KEY;
    let expected_initial =
        (initial_version == FormatVersion::V3).then_some(serde_json::json!("old-read"));
    for schema in [to.schema(), current.schema()] {
        let actual_initial = schema
            .field(1)
            .metadata()
            .get(initial)
            .map(|value| serde_json::from_str::<serde_json::Value>(value).unwrap());
        assert_eq!(actual_initial, expected_initial);
    }
    assert_eq!(to.planning_facts.partition_source_column_ordinals(), None);
    assert!(
        to.planning_facts
            .column_facts()
            .iter()
            .all(|fact| { fact.write_default().is_none() && fact.write_input().is_none() })
    );
    assert_eq!(
        current.planning_facts.partition_source_column_ordinals(),
        Some([0].as_slice())
    );
    assert_eq!(
        to.planning_facts.unique_constraints()[0].column_ordinals(),
        &[0]
    );
    assert_eq!(
        current.planning_facts.unique_constraints()[0].column_ordinals(),
        &[2]
    );
    assert_eq!(
        to.planning_facts.foreign_key_constraints()[0].local_column_ordinals(),
        &[0]
    );
    assert_eq!(
        to.version.as_deref(),
        Some(old_schema_id.to_le_bytes().as_slice())
    );
    assert_eq!(
        current.version.as_deref(),
        Some(current_schema_id.to_le_bytes().as_slice())
    );
    assert_eq!(
        to.statistics_data_version,
        Some(crate::statistics_codec::statistics_data_version(
            &uuid,
            Some(101)
        ))
    );
    assert_eq!(
        current.statistics_data_version,
        Some(crate::statistics_codec::statistics_data_version(
            &uuid,
            Some(102)
        ))
    );
    let current_revision = connector
        .exact_semantic_revision(&to.table, ConnectorReadSelector::Current)
        .unwrap();
    assert_eq!(
        current_revision.canonical_read_point(),
        Some(ConnectorCanonicalReadPoint::Snapshot(Some(102)))
    );
    let current_payload = connector.table_payload(&current.table).unwrap();
    let projection = projected_schema(&current_payload, &[0, 1, 2]).unwrap();
    assert_eq!(
        projection.fields().iter().collect::<Vec<_>>(),
        current.schema().fields().iter().take(3).collect::<Vec<_>>()
    );
    let payload = connector.table_payload(&to.table).unwrap();
    let statistics_pin = |metadata: &ConnectorTableMetadata| {
        crate::catalog_control::statistics::original_statistics_pin(
            metadata.source_read_facts().unwrap(),
            &owner,
            &payload,
        )
        .map(|(snapshot, _)| snapshot)
    };
    assert_eq!(statistics_pin(&to).unwrap(), Some(101));
    assert_eq!(statistics_pin(&current).unwrap(), Some(102));
    assert_eq!(
        statistics_pin(&foreign).unwrap_err().kind(),
        ConnectorErrorKind::InvalidRequest
    );
    let info = payload.table_info.unwrap();
    assert_eq!(info.current_snapshot_id, Some(102));
    assert_eq!(info.schema_id, current_schema_id);
    let real: crate::iceberg::spec::TableMetadata =
        serde_json::from_str(info.serialized_metadata.as_deref().unwrap()).unwrap();
    assert_eq!(real.current_snapshot_id(), Some(102));
    assert_eq!(real.current_schema_id(), current_schema_id);
    let error = with_pure_schema_creation(&request.context, |creation| {
        build_table_metadata(
            TableMetadataBuildInput {
                descriptor: &connector.descriptor,
                incarnation: connector.incarnation,
                request: request.clone(),
                loaded: physical.clone(),
                table_name: "t".to_string(),
                metadata_table_type: Some(MetadataTableType::Files),
                snapshots: crate::catalog::SnapshotLoading::All,
                projection: TableMetadataProjection::SnapshotTo(101),
            },
            creation,
        )
        .map_err(metadata_creation_error)
    })
    .err()
    .expect("metadata aliases cannot masquerade as snapshot sources");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
}

pub(super) mod fixtures;
mod prepared_files;
mod prepared_windows;
