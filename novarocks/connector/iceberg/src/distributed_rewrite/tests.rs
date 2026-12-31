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

use std::collections::BTreeSet;

use super::*;

fn dv(path: &str) -> IcebergDeleteFileInfo {
    IcebergDeleteFileInfo {
        record_count: Some(1),
        partition_data_json: Some(r#"{"version":1,"values":[]}"#.to_string()),
        path: path.to_string(),
        file_format: IcebergDeleteFileFormat::Puffin,
        file_content: IcebergDeleteFileContent::Position,
        length: Some(1024),
        content_offset: Some(4),
        content_size_in_bytes: Some(32),
        sequence_number: Some(7),
        partition_spec_id: Some(0),
        partition_key: None,
        referenced_data_file: Some("s3://bucket/data-1.parquet".to_string()),
        equality_column_names: Vec::new(),
        equality_field_ids: Vec::new(),
    }
}

fn live(paths: &[&str]) -> BTreeSet<EntryIdentity> {
    paths
        .iter()
        .map(|path| delete_entry_identity(&dv(path)).unwrap())
        .collect()
}
#[test]
fn optimize_planning_rejects_a_replaced_captured_object_before_send() {
    let uuid = uuid::Uuid::from_u128(42);
    let expected =
        novarocks_connector_types::ConnectorTableObjectId::try_new(Bytes::from(uuid.to_string()))
            .unwrap();
    async_plan::validate_expected_rewrite_object(Some(&expected), uuid).unwrap();
    let error =
        async_plan::validate_expected_rewrite_object(Some(&expected), uuid::Uuid::from_u128(43))
            .unwrap_err();
    assert_eq!(
        error.table_object_binding_failure(),
        Some(novarocks_connector_types::ConnectorTableObjectBindingFailure::Replaced)
    );
    assert!(error.to_string().contains("TARGET_REPLACED"));
    assert_eq!(
        error.public_failure_detail(),
        Some("TARGET_REPLACED: Iceberg optimize target changed before rewrite planning")
    );
}

fn optimize_file(path: &str, size: i64, spec: i32, partition: &str) -> IcebergDataFileInfo {
    let mut file = IcebergDataFileInfo::for_test(path, size, 1);
    file.partition_spec_id = Some(spec);
    file.partition_key = Some(partition.to_owned());
    file
}

#[test]
fn optimize_selects_multiple_small_files_and_skips_singleton_partitions() {
    let groups = plan_optimize_groups(
        vec![
            optimize_file("a1", 10, 0, "a"),
            optimize_file("a2", 10, 0, "a"),
            optimize_file("b1", 10, 0, "b"),
            optimize_file("large", 101, 0, "a"),
        ],
        0,
        100,
    )
    .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0]
            .data_files
            .iter()
            .map(|f| f.path.as_str())
            .collect::<Vec<_>>(),
        ["a1", "a2"]
    );
    assert!(groups[0].owned_data_delete_files.is_empty());
}

#[test]
fn optimize_includes_delete_bearing_files_regardless_of_size_and_only_attached_deletes() {
    let mut file = optimize_file("s3://bucket/data-1.parquet", 1000, 0, "a");
    file.delete_files.push(dv("s3://bucket/attached.puffin"));
    let groups =
        plan_optimize_groups(vec![file, optimize_file("singleton", 1, 0, "b")], 0, 100).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].data_files.len(), 1);
    assert_eq!(
        groups[0].owned_data_delete_files,
        live(&["s3://bucket/attached.puffin"])
            .into_iter()
            .collect::<Vec<_>>()
    );
}

#[test]
fn optimize_old_spec_rewrites_all_candidates_but_keeps_size_exclusions() {
    let groups = plan_optimize_groups(
        vec![
            optimize_file("old", 10, 0, "a"),
            optimize_file("current", 10, 1, "b"),
            optimize_file("large", 101, 0, "c"),
        ],
        1,
        100,
    )
    .unwrap();
    let files = groups
        .iter()
        .flat_map(|g| &g.data_files)
        .map(|f| f.path.as_str())
        .collect::<BTreeSet<_>>();
    assert_eq!(files, BTreeSet::from(["old", "current"]));
}

#[test]
fn optimize_zero_selection_is_a_noop() {
    assert!(plan_optimize_groups(Vec::new(), 0, 100).unwrap().is_empty());
    assert!(
        plan_optimize_groups(vec![optimize_file("only", 100, 0, "a")], 0, 100)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn data_groups_are_partition_owned_and_stably_sorted() {
    let mut a = IcebergDataFileInfo::for_test("s3://bucket/a.parquet", 10, 1);
    a.partition_spec_id = Some(2);
    a.partition_key = Some("{\"day\":1}".to_string());
    let mut b = IcebergDataFileInfo::for_test("s3://bucket/b.parquet", 20, 2);
    b.partition_spec_id = Some(2);
    b.partition_key = Some("{\"day\":1}".to_string());
    let mut c = IcebergDataFileInfo::for_test("s3://bucket/c.parquet", 30, 3);
    c.partition_spec_id = Some(2);
    c.partition_key = Some("{\"day\":2}".to_string());
    let groups = group_data_files(vec![c, b, a]).expect("groups");
    assert_eq!(groups.len(), 2);
    assert_eq!(
        groups
            .iter()
            .map(|group| group.data_files.len())
            .sum::<usize>(),
        3
    );
    assert!(groups.iter().all(|group| {
        group
            .data_files
            .windows(2)
            .all(|pair| pair[0].path < pair[1].path)
    }));
}

#[test]
fn shared_puffin_vectors_keep_distinct_identity_and_digest() {
    let first = dv("s3://bucket/shared.puffin");
    let mut second = first.clone();
    second.content_offset = Some(first.content_offset.unwrap() + 128);
    let mut file = IcebergDataFileInfo::for_test("s3://bucket/a.parquet", 10, 1);
    file.delete_files = vec![second.clone(), first];
    let groups = group_data_files(vec![file.clone()]).unwrap();
    assert_eq!(groups[0].owned_data_delete_files.len(), 2);
    let encoded = serde_json::to_vec(&groups[0]).unwrap();
    let decoded: IcebergFrozenRewriteGroupV1 = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(
        decoded.owned_data_delete_files,
        groups[0].owned_data_delete_files
    );
    let mut old_shape = serde_json::to_value(&groups[0]).unwrap();
    old_shape["selected_position_delete_files"] = serde_json::json!([]);
    assert!(serde_json::from_value::<IcebergFrozenRewriteGroupV1>(old_shape).is_err());
    file.delete_files.reverse();
    let reverse = group_data_files(vec![file.clone()]).unwrap();
    assert_eq!(groups[0].group_digest_hex, reverse[0].group_digest_hex);
    file.delete_files[0].content_size_in_bytes = Some(second.content_size_in_bytes.unwrap() + 1);
    let changed = group_data_files(vec![file]).unwrap();
    assert_ne!(groups[0].group_digest_hex, changed[0].group_digest_hex);
}

fn shared_equality() -> IcebergDeleteFileInfo {
    IcebergDeleteFileInfo {
        record_count: Some(1),
        partition_data_json: Some(r#"{"version":1,"values":[]}"#.to_string()),
        path: "s3://bucket/shared-delete.parquet".to_string(),
        file_format: IcebergDeleteFileFormat::Parquet,
        file_content: IcebergDeleteFileContent::Equality,
        length: Some(8),
        content_offset: None,
        content_size_in_bytes: None,
        sequence_number: Some(3),
        partition_spec_id: Some(0),
        partition_key: None,
        referenced_data_file: None,
        equality_column_names: vec!["id".to_string()],
        equality_field_ids: vec![1],
    }
}

pub(super) fn evolved_metadata() -> crate::iceberg::spec::TableMetadata {
    use crate::iceberg::spec::{
        FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
        TableMetadataBuilder, Transform, Type, UnboundPartitionSpec,
    };
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "$path", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let identity = UnboundPartitionSpec::builder()
        .add_partition_field(1, "id", Transform::Identity)
        .unwrap()
        .build();
    TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "s3://bucket/table".into(),
        FormatVersion::V2,
        Default::default(),
    )
    .unwrap()
    .add_default_partition_spec(identity)
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

#[test]
fn optimize_keeps_global_deletes_and_removes_only_the_selected_vector_for_file_filters() {
    let metadata = evolved_metadata();
    let mut file = optimize_file("s3://bucket/data-1.parquet", 1000, 1, "a");
    let mut local = shared_equality();
    local.partition_spec_id = Some(1);
    local.path = "s3://bucket/local.parquet".into();
    let mut positions = local.clone();
    positions.file_content = IcebergDeleteFileContent::Position;
    positions.path = "s3://bucket/positions.parquet".into();
    positions.equality_column_names.clear();
    positions.equality_field_ids.clear();
    let vector = dv("s3://bucket/shared.puffin");
    let vector_id = delete_entry_identity(&vector).unwrap();
    file.delete_files = vec![shared_equality(), local, positions, vector];
    let groups = plan_optimize_groups(vec![file], 1, 100).unwrap();
    let scoped = select_removals(
        groups.clone(),
        &selection::RewriteScope {
            limited_partitions: true,
            ..Default::default()
        },
        &metadata,
    )
    .unwrap();
    assert_eq!(scoped[0].data_files[0].delete_files.len(), 4);
    assert_eq!(scoped[0].owned_data_delete_files.len(), 3);
    assert!(
        !scoped[0]
            .owned_data_delete_files
            .contains(&delete_entry_identity(&shared_equality()).unwrap())
    );
    let selected = select_removals(
        groups,
        &selection::RewriteScope {
            limited_files: true,
            ..Default::default()
        },
        &metadata,
    )
    .unwrap();
    assert_eq!(selected[0].owned_data_delete_files, [vector_id]);
    assert_eq!(selected[0].data_files[0].delete_files.len(), 4);
}

#[test]
fn shared_delete_file_has_one_canonical_owner() {
    let delete = shared_equality();
    let mut a = IcebergDataFileInfo::for_test("s3://bucket/a.parquet", 10, 1);
    a.partition_key = Some("a".to_string());
    a.delete_files.push(delete.clone());
    let mut b = IcebergDataFileInfo::for_test("s3://bucket/b.parquet", 10, 1);
    b.partition_key = Some("b".to_string());
    b.delete_files.push(delete);
    let groups = group_data_files(vec![b, a]).expect("groups");
    assert_eq!(
        groups
            .iter()
            .flat_map(|group| &group.owned_data_delete_files)
            .filter(|path| path.path() == "s3://bucket/shared-delete.parquet")
            .count(),
        1
    );
}

#[test]
fn canonical_json_and_artifact_digest_are_deterministic() {
    let mut first = std::collections::HashMap::new();
    first.insert("z".to_string(), vec![1_u8]);
    first.insert("a".to_string(), vec![2_u8]);
    let mut second = std::collections::HashMap::new();
    second.insert("a".to_string(), vec![2_u8]);
    second.insert("z".to_string(), vec![1_u8]);
    assert_eq!(
        canonical_json(&first).unwrap(),
        canonical_json(&second).unwrap()
    );
    assert_eq!(artifact_digest(b"same"), artifact_digest(b"same"));
    assert_ne!(artifact_digest(b"same"), artifact_digest(b"different"));
}
fn admission_runtime(
    catalog_type: &str,
) -> (
    tokio::runtime::Runtime,
    tempfile::TempDir,
    Arc<IcebergMetadataContext>,
    std::net::TcpListener,
) {
    let warehouse = tempfile::tempdir().expect("warehouse");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("HMS probe listener");
    listener.set_nonblocking(true).expect("nonblocking probe");
    let mut properties = vec![
        ("iceberg.catalog.type".to_string(), catalog_type.to_string()),
        (
            "iceberg.catalog.warehouse".to_string(),
            warehouse.path().display().to_string(),
        ),
    ];
    if catalog_type == "rest" {
        properties.push((
            "uri".to_string(),
            format!(
                "http://{}",
                listener.local_addr().expect("listener address")
            ),
        ));
    }
    if catalog_type == "hive" {
        properties.push((
            "hive.metastore.uris".to_string(),
            format!(
                "thrift://{}",
                listener.local_addr().expect("listener address")
            ),
        ));
    }
    let (executor, runtime) = runtime_for_properties(&properties);
    (executor, warehouse, runtime, listener)
}

fn runtime_for_properties(
    properties: &[(String, String)],
) -> (tokio::runtime::Runtime, Arc<IcebergMetadataContext>) {
    let executor = tokio::runtime::Runtime::new().expect("runtime");
    let configuration = crate::catalog_config::parse_catalog_configuration("ice", properties)
        .expect("configuration");
    let binding = crate::access_binding::IcebergReadBinding::new(
        None,
        novarocks_fs::FsAccessResolver::new(),
        Arc::new(novarocks_fs::TokioFileIoRuntime::new(
            executor.handle().clone(),
        )),
        novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
        Arc::new(novarocks_fs::TokioFileIoSpawner::new(
            executor.handle().clone(),
        )),
    );
    let runtime = Arc::new(
        IcebergMetadataContext::try_new(
            crate::catalog_control::IcebergCatalogControlState::new(configuration),
            crate::resources::IcebergMetadataResources::new(binding, executor.handle().clone()),
        )
        .expect("control runtime"),
    );
    (executor, runtime)
}

#[test]
fn same_generation_rewrite_and_write_begin_declare_the_same_original_rest_route() {
    use novarocks_connector_api::connector::write_stack::session::ConnectorWriteControl;
    use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion, ConnectorName};
    use novarocks_resource_api::{NetworkServiceOrigin, SharedDependency};

    let (_executor, warehouse, runtime, listener) = admission_runtime("rest");
    let descriptor = CatalogConnectorBinding {
        connector_name: ConnectorName::parse("iceberg").unwrap(),
        catalog_name: CatalogName::parse("ice").unwrap(),
    };
    let incarnation = LocalConnectorBindingEpoch::from_bytes([9; 16]);
    let connector = Arc::new(IcebergMetadata::new(
        descriptor.clone(),
        incarnation,
        runtime.clone(),
    ));
    let rewrite = IcebergDistributedRewriteControl::new(
        descriptor.clone(),
        incarnation,
        runtime.clone(),
        connector,
    )
    .unwrap();
    let write = crate::commit::write_stack::control::IcebergWriteSessionControl::new(
        novarocks_connector_types::ConnectorWriteBinding::new(
            CatalogHandle::new(descriptor.catalog_name, CatalogVersion::from_bytes([3; 32])),
            descriptor.connector_name.clone(),
        ),
        incarnation,
        runtime.clone(),
    );
    assert!(Arc::ptr_eq(write.runtime(), &runtime));
    assert!(Arc::ptr_eq(&rewrite.runtime, &runtime));
    assert_eq!(write.binding_key(), &rewrite.key);
    let planning = rewrite.planning_initial_dependencies().unwrap();
    let beginning = write.rewrite_begin_initial_dependencies().unwrap();
    let expected = SharedDependency::Network(
        NetworkServiceOrigin::from_selected_url(
            &url::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap(),
        )
        .unwrap(),
    );
    assert_eq!(planning, vec![expected.clone()]);
    assert_eq!(beginning, vec![expected]);
    assert_admission_left_no_io(&warehouse, &listener);
}

fn admission_context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(30),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context")
}

fn admission_table(
    selected_catalog_name: novarocks_connector_types::CatalogName,
) -> ConnectorTableHandle {
    ConnectorTableHandle::try_new(selected_catalog_name, Bytes::from_static(br#"{"namespace":"db","table":"absent","metadata_location":null,"table_info":null,"metadata_columns":[],"metadata_table_type":null,"prepared_files":[],"explicit_files":null}"#)).expect("table handle")
}

fn assert_admission_left_no_io(warehouse: &tempfile::TempDir, listener: &std::net::TcpListener) {
    assert_eq!(
        std::fs::read_dir(warehouse.path())
            .expect("warehouse inventory")
            .count(),
        0
    );
    let error = listener
        .accept()
        .expect_err("admission must not connect to HMS");
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
}

#[test]
fn rewrite_preparation_retains_complete_input_declarations() {
    use crate::iceberg::spec::{
        FormatVersion, NestedField, PartitionSpec, PrimitiveType, SortOrder, TableMetadataBuilder,
        Transform, Type,
    };
    let declaration = crate::iceberg::spec::Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                2,
                "name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                3,
                "bytes",
                Type::Primitive(PrimitiveType::Binary),
            )),
            Arc::new(NestedField::required(
                4,
                "fixed",
                Type::Primitive(PrimitiveType::Fixed(4)),
            )),
            Arc::new(NestedField::optional(
                5,
                "recorded_at",
                Type::Primitive(PrimitiveType::Timestamptz),
            )),
        ])
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(declaration.clone())
        .with_spec_id(0)
        .add_partition_field("name", "name", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let metadata = TableMetadataBuilder::new(
        declaration,
        spec.into_unbound(),
        SortOrder::unsorted_order(),
        "file:///warehouse/db/t".to_string(),
        FormatVersion::V3,
        std::collections::HashMap::from([(
            crate::schema_mapping::nominal_declaration::PROPERTY.to_string(),
            r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"}]}"#.to_string(),
        )]),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let owner = LocalConnectorBindingKey {
        catalog_name: novarocks_connector_types::CatalogName::parse("ice").unwrap(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
    };
    for row_lineage in [false, true] {
        let operation = ConnectorDistributedRewriteOperation::OptimizeDataFiles {
            table: admission_table(owner.catalog_name.clone()),
            file_size_threshold_bytes: 1024,
        };
        let request = ConnectorDistributedRewritePlanningRequest::try_new(
            novarocks_connector_types::testkit::connector_write_operation_id(),
            owner.clone(),
            operation,
            admission_context(),
        )
        .unwrap();
        let mut layout = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut layout,
                &mut work,
            );
        let physical = Arc::new(
            crate::iceberg::arrow::schema_to_arrow_schema(metadata.current_schema()).unwrap(),
        );
        let source = rewrite_input_schema(physical, row_lineage);
        if row_lineage {
            for name in [ICEBERG_ROW_ID_COL, ICEBERG_LAST_UPDATED_SEQ_COL] {
                assert!(source.field_with_name(name).unwrap().is_nullable());
            }
        }
        let execution = rewrite_execution_schema(&metadata, row_lineage, &mut creation).unwrap();
        let preparation = rewrite_preparation(
            &owner,
            &request,
            ConnectorWriteIntent::RewriteDataFiles,
            &source,
            &execution,
            row_lineage,
            &metadata,
        )
        .unwrap();
        for (ordinal, source_field) in source.fields().iter().enumerate() {
            let actual = preparation
                .input()
                .fields()
                .into_iter()
                .find(|field| field.field().name() == source_field.name())
                .unwrap();
            let expected = execution.binding(ordinal).unwrap();
            assert_eq!(actual.execution_type(), Some(expected));
            assert_eq!(actual.field().data_type(), expected.data_type());
            assert_eq!(actual.field().is_nullable(), expected.nullable());
            assert_eq!(source_field.is_nullable(), expected.nullable());
            assert_eq!(actual.field().metadata(), source_field.metadata());
        }
        assert_eq!(
            preparation.input().fields()[0].field().data_type(),
            &DataType::Int8
        );

        use crate::commit::{
            freeze_rewrite_write_input_request, freeze_write_input_request,
            validate_session_write_input_request,
        };
        use novarocks_connector_api::connector::ConnectorWriteInputRequest;
        use novarocks_connector_types::ConnectorWriteFieldRequest;
        let requests = |fields: &[ConnectorWriteFieldBinding]| {
            fields
                .iter()
                .map(|field| {
                    assert!(field.storage_type().is_none());
                    ConnectorWriteFieldRequest::try_new_typed(
                        field.field().clone(),
                        field.execution_type().unwrap().clone(),
                    )
                    .unwrap()
                })
                .collect()
        };
        let proposed = match preparation.input() {
            ConnectorWriteInputShape::Data { fields } => ConnectorWriteInputRequest::Data {
                fields: requests(fields),
            },
            ConnectorWriteInputShape::RowLineage {
                data_fields,
                row_identity_fields,
            } => ConnectorWriteInputRequest::RowLineage {
                data_fields: requests(data_fields),
                row_identity_fields: requests(row_identity_fields),
            },
            _ => unreachable!("rewrite has data or lineage input"),
        };
        let context = admission_context();
        let exact = freeze_rewrite_write_input_request(&metadata, &proposed, &context).unwrap();
        validate_session_write_input_request(&proposed, &exact, &context).unwrap();
        let ordinary = freeze_write_input_request(&metadata, &proposed, &context).unwrap();
        assert!(validate_session_write_input_request(&proposed, &ordinary, &context).is_err());

        let data_fields = |input: ConnectorWriteInputRequest| match input {
            ConnectorWriteInputRequest::Data { fields } => fields,
            ConnectorWriteInputRequest::RowLineage {
                data_fields,
                row_identity_fields,
            } => {
                assert_eq!(row_identity_fields.len(), 2);
                assert!(row_identity_fields.iter().all(|field| {
                    field.field().is_nullable() && field.field().data_type() == &DataType::Int64
                }));
                data_fields
            }
            _ => unreachable!("rewrite has data or lineage input"),
        };
        let exact_fields = data_fields(exact);
        let ordinary_fields = data_fields(ordinary);
        let expected = [
            (DataType::Int8, DataType::Int8),
            (DataType::Utf8, DataType::Utf8View),
            (DataType::Binary, DataType::BinaryView),
            (DataType::FixedSizeBinary(4), DataType::Binary),
            (DataType::FixedSizeBinary(14), DataType::FixedSizeBinary(14)),
        ];
        for (ordinal, (exact_type, ordinary_type)) in expected.iter().enumerate() {
            let field = &exact_fields[ordinal];
            assert_eq!(field.field().data_type(), exact_type);
            assert_eq!(ordinary_fields[ordinal].field().data_type(), ordinary_type);
            assert_eq!(field.execution_type(), execution.binding(ordinal));
            assert!(field.storage_type().is_none());
            assert_eq!(
                field
                    .field()
                    .metadata()
                    .get(parquet::arrow::PARQUET_FIELD_ID_META_KEY),
                Some(&(ordinal + 1).to_string())
            );
        }
        assert!(!exact_fields[3].field().is_nullable());
        assert!(matches!(
            exact_fields[4]
                .execution_type()
                .unwrap()
                .value_type()
                .kind(),
            novarocks_scalar_types::ValueKind::Temporal(
                novarocks_scalar_types::TemporalType::TimestampWithTimeZone(_)
            )
        ));
        assert_eq!(
            ordinary_fields[3].storage_type().unwrap().data_type(),
            &DataType::FixedSizeBinary(4)
        );
    }
}

#[test]
fn data_rewrite_checks_payload_before_writing_plan_artifacts() {
    use crate::iceberg::spec::{
        FormatVersion, NestedField, PrimitiveType, Schema, Type, VariantType,
    };
    use novarocks_connector_types::{CatalogName, ConnectorName};
    fn files(root: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
        fn walk(
            path: &std::path::Path,
            output: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
        ) {
            for entry in std::fs::read_dir(path).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, output);
                } else {
                    output.insert(path.clone(), std::fs::read(&path).unwrap());
                }
            }
        }
        let mut output = std::collections::BTreeMap::new();
        walk(root, &mut output);
        output
    }
    for data_type in [
        Type::Variant(VariantType),
        Type::Primitive(PrimitiveType::Uuid),
    ] {
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let (executor, runtime) = runtime_for_properties(&warehouse.catalog_properties());
        // An external engine authors the schema. NovaRocks only observes the
        // metadata registered for the exact REST table identity.
        let table_location = format!("{}/db/t", warehouse.warehouse());
        let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
            Schema::builder()
                .with_fields(vec![NestedField::optional(1, "payload", data_type).into()])
                .build()
                .unwrap(),
            crate::iceberg::spec::PartitionSpec::unpartition_spec(),
            crate::iceberg::spec::SortOrder::unsorted_order(),
            table_location,
            FormatVersion::V3,
            std::collections::HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let ident = crate::iceberg::TableIdent::new(
            crate::iceberg::NamespaceIdent::new("db".into()),
            "t".into(),
        );
        let registered = executor.block_on(warehouse.register_external_table(&ident, &metadata));
        assert_eq!(registered.metadata().uuid(), metadata.uuid());
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("ice").unwrap(),
        };
        let incarnation = LocalConnectorBindingEpoch::from_bytes([8; 16]);
        let connector = Arc::new(IcebergMetadata::new(
            descriptor.clone(),
            incarnation,
            runtime.clone(),
        ));
        let adapter =
            IcebergDistributedRewriteControl::new(descriptor, incarnation, runtime, connector)
                .unwrap();
        let table = ConnectorTableHandle::try_new(adapter.key.catalog_name.clone(), Bytes::from_static(br#"{"namespace":"db","table":"t","metadata_location":null,"table_info":null,"metadata_columns":[],"metadata_table_type":null,"prepared_files":[],"explicit_files":null}"#)).unwrap();
        let context = admission_context();
        let observed = adapter
            .runtime
            .observe_table_for_request("db", "t", &context)
            .expect("externally registered table must load before rewrite admission");
        assert_eq!(observed.table.metadata().uuid(), metadata.uuid());
        let request = ConnectorDistributedRewritePlanningRequest::try_new(
            novarocks_connector_types::testkit::connector_write_operation_id(),
            adapter.key.clone(),
            ConnectorDistributedRewriteOperation::OptimizeDataFiles {
                table,
                file_size_threshold_bytes: 1024,
            },
            context,
        )
        .unwrap();
        let before = files(warehouse.path());
        let commits = warehouse
            .requests_to("POST", "/v1/namespaces/db/tables/t")
            .len();
        let mut layout = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut layout,
                &mut work,
            );
        let result = adapter.plan_rewrite(request, &mut creation);
        result.unwrap();
        assert_eq!(
            files(warehouse.path()),
            before,
            "empty rewrite planning writes nothing"
        );
        assert_eq!(
            warehouse
                .requests_to("POST", "/v1/namespaces/db/tables/t")
                .len(),
            commits
        );
    }
}

#[test]
fn planning_refuses_hms_before_rewrite_artifacts() {
    use novarocks_connector_types::{CatalogName, ConnectorName};
    let (_executor, warehouse, runtime, listener) = admission_runtime("hive");
    let descriptor = CatalogConnectorBinding {
        connector_name: ConnectorName::parse("iceberg").expect("connector"),
        catalog_name: CatalogName::parse("ice").expect("instance"),
    };
    let incarnation = LocalConnectorBindingEpoch::from_bytes([8; 16]);
    let connector = Arc::new(IcebergMetadata::new(
        descriptor.clone(),
        incarnation,
        runtime.clone(),
    ));
    let adapter =
        IcebergDistributedRewriteControl::new(descriptor, incarnation, runtime, connector)
            .expect("adapter");
    {
        let operation = ConnectorDistributedRewriteOperation::OptimizeDataFiles {
            table: admission_table(adapter.key.catalog_name.clone()),
            file_size_threshold_bytes: 1024,
        };
        let request = ConnectorDistributedRewritePlanningRequest::try_new(
            novarocks_connector_types::testkit::connector_write_operation_id(),
            adapter.key.clone(),
            operation,
            admission_context(),
        )
        .expect("request");
        let mut layout = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut layout,
                &mut work,
            );
        let error = adapter
            .plan_rewrite(request, &mut creation)
            .expect_err("catalog admission must refuse planning");
        let novarocks_connector_types::PureConnectorCompileError::Connector(error) = error else {
            panic!("catalog admission must retain its connector cause");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(error.to_string().contains("read-only compatibility entry"));
        // Rejected requests retain no attempt content in the adapter.
        assert_admission_left_no_io(&warehouse, &listener);
    }
}
#[test]
fn frozen_rewrite_artifacts_accept_large_groups_and_many_cohorts() {
    let mut artifact = IcebergFrozenRewriteArtifactV1 {
        sort_order: None,
        version: ARTIFACT_VERSION,
        operation_kind: novarocks_connector_api::connector::REWRITE_DATA_FILES_KIND.to_string(),
        namespace: "db".to_string(),
        table: "t".to_string(),
        table_uuid: "uuid".to_string(),
        target_ref: "main".to_string(),
        base_snapshot_id: Some(1),
        base_sequence_number: 1,
        schema_id: 0,
        default_spec_id: 0,
        groups: vec![IcebergFrozenRewriteGroupV1::default()],
    };
    artifact.groups[0]
        .data_files
        .push(IcebergDataFileInfo::for_test(
            &"x".repeat(1024 * 1024 + 1),
            1,
            1,
        ));
    assert!(artifact.canonical_bytes().unwrap().len() > 1024 * 1024);
    artifact.groups = vec![IcebergFrozenRewriteGroupV1::default(); 4097];
    assert!(artifact.canonical_bytes().is_ok());
}
