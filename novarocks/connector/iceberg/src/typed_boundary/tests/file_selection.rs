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

//! The private request cache lets this test pass the final offer independently
//! of the effective predicate, without substituting a catalog or a split list.
use super::super::*;
use super::fixtures::{CASES, Selection, data_files, next_batch};
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadDynamicFilterSnapshot, ConnectorSplitManager,
};

mod partitions;

#[test]
fn ordinary_table_selects_files_in_one_manifest_before_range_expansion() {
    let (executor, _warehouse, template, _) = prepared_source_relation_tests::inventory_fixture();
    let files = data_files("memory:///table")
        .into_iter()
        .map(|file| (file, 7))
        .collect();
    let physical = executor.block_on(crate::read_snapshot::tests::table(vec![files], None, false));
    let metadata = physical.metadata();
    let name = SchemaTableName::try_new("db", "t").unwrap();
    let boundary = Arc::new(template.for_request_with_pinned_table(
        template.prepared_source_request_context().unwrap(),
        name.clone(),
        IcebergPhysicalTable::new(physical.clone()),
    ));
    let adapter = boundary.read_runtime_adapter();
    let session =
        ConnectorSession::try_new("q", "u", "UTC", "en_US", std::time::SystemTime::UNIX_EPOCH)
            .unwrap();
    let open = |selection: Selection, pinned| {
        let handle = pinned_table_handle_with_schema(
            &name,
            metadata,
            Some(77),
            metadata.current_schema().clone(),
            pinned,
        )
        .unwrap()
        .with_static_manifest_pruning();
        let (request, filter) = selection.request(&adapter, session.clone(), &handle, 77);
        let mut owner = None;
        let source = executor.block_on(adapter.get_splits(request, &mut owner));
        assert!(owner.is_none());
        source.map(|source| (source, filter))
    };
    for selection in CASES {
        let (mut source, filter) = open(selection, None).unwrap();
        selection.check(&adapter, source.as_mut(), &filter, metadata.location());
        source.close().unwrap();
    }
    for paths in [vec![], vec!["memory:///table/data/M.parquet"]] {
        let pinned = IcebergPinnedDataFileSet::try_new(paths.iter().copied()).unwrap();
        let (mut source, _) = open(Selection::Extremes, Some(pinned)).unwrap();
        let everything = ConnectorReadDynamicFilterSnapshot::all_complete();
        let batch = next_batch(source.as_mut(), 8, &everything).unwrap();
        assert!(batch.no_more_splits());
        let actual = batch
            .splits()
            .iter()
            .map(|split| match adapter.split(split).unwrap() {
                crate::typed_read::IcebergReadSplit::Data(data) => data.path(),
                _ => panic!("expected data split"),
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, paths);
        source.close().unwrap();
    }
    let missing =
        IcebergPinnedDataFileSet::try_new(["memory:///table/data/missing.parquet"]).unwrap();
    assert_eq!(
        open(Selection::All, Some(missing)).err().unwrap().kind(),
        ConnectorErrorKind::CorruptData
    );
    executor
        .block_on(physical.file_io().delete("memory:///manifest-0.avro"))
        .unwrap();
    let (mut source, filter) = open(Selection::Extremes, None).unwrap();
    let failure = next_batch(source.as_mut(), 1, &filter).unwrap_err();
    assert!(failure.message().contains("load manifest"), "{failure:?}");
    source.close().unwrap();
}

/// ANALYZE fixes a snapshot and a schema when it selects columns. The table is
/// loaded again before the scan opens, possibly with more columns by then.
#[test]
fn a_snapshot_read_in_a_schema_ignores_later_schema_changes() {
    use crate::fixtures::statistics::{linear, schema, table_metadata};
    let columns = [
        (1, "id", PrimitiveType::Int),
        (2, "added", PrimitiveType::Int),
        (3, "later", PrimitiveType::Int),
    ];
    let evolved = |changes: usize| {
        let schemas = (0..=changes)
            .map(|last| schema(&columns[..=last]))
            .collect::<Vec<_>>();
        table_metadata("file:///schema-pin", &schemas, &linear(1), Vec::new())
    };
    let name = SchemaTableName::try_new("db", "t").unwrap();
    let read = |metadata: &TableMetadata, version| {
        let handle = table_handle_for_version(&name, metadata, version, None).unwrap();
        assert_eq!(handle.snapshot_id(), Some(1));
        let schema = handle.parse_table_schema().unwrap();
        let fields = schema.as_struct().fields().iter();
        fields.map(|field| field.id).collect::<Vec<_>>()
    };
    let selected = ConnectorReadRelationVersion::SnapshotInSchema {
        snapshot_id: 1,
        schema_id: 1,
    };
    for changes in [1, 2] {
        let metadata = evolved(changes);
        assert_eq!(read(&metadata, selected), [1, 2]);
        let time_travel = ConnectorReadRelationVersion::SnapshotId(1);
        assert_eq!(read(&metadata, time_travel), [1]);
    }
    assert_eq!(
        read(&evolved(2), ConnectorReadRelationVersion::Current),
        [1, 2, 3]
    );
    let missing = table_handle_for_version(&name, &evolved(0), selected, None).unwrap_err();
    assert_eq!(missing.kind(), ConnectorErrorKind::NotFound);
}

mod mv_target_selection {
    use super::*;
    use bytes::Bytes;

    fn fixture() -> (
        TableMetadata,
        ConnectorMvTargetPartitionSelection,
        IcebergReadSnapshot,
    ) {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "region",
                    Type::Primitive(PrimitiveType::String),
                ))])
                .build()
                .expect("schema"),
        );
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(7)
            .add_partition_field("region", "region_part", Transform::Identity)
            .expect("partition field")
            .build()
            .expect("partition spec");
        let builder = crate::iceberg::spec::TableMetadataBuilder::new(
            schema.as_ref().clone(),
            spec,
            crate::iceberg::spec::SortOrder::unsorted_order(),
            "file:///mv-target-selection".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .expect("metadata builder");
        let snapshot = crate::iceberg::spec::Snapshot::builder()
            .with_snapshot_id(41)
            .with_parent_snapshot_id(None)
            .with_sequence_number(1)
            .with_timestamp_ms(1_700_000_000_000)
            .with_manifest_list("file:///mv-target-selection/metadata/snap-41.avro".to_string())
            .with_summary(crate::iceberg::spec::Summary {
                operation: crate::iceberg::spec::Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();
        let metadata = builder
            .add_snapshot(snapshot)
            .expect("snapshot")
            .build()
            .expect("metadata")
            .metadata;
        let spec = metadata
            .partition_spec_by_id(metadata.default_partition_spec_id())
            .expect("default spec");
        let field = &spec.fields()[0];
        let selection = ConnectorMvTargetPartitionSelection::try_new(
            novarocks_connector_types::ConnectorTableObjectId::try_new(Bytes::from(
                metadata.uuid().to_string(),
            ))
            .expect("object id"),
            crate::storage_inspector::exact_partition_spec_version(spec.spec_id()),
            vec![
                novarocks_connector_api::connector::MvExactPartitionField::try_new(
                    Bytes::copy_from_slice(&field.field_id.to_be_bytes()),
                    Bytes::copy_from_slice(&field.source_id.to_be_bytes()),
                    MvExactPartitionTransform::Identity,
                )
                .expect("field"),
            ],
            vec![vec![ConnectorMvPartitionValue::String(Arc::from("emea"))]],
            41,
        )
        .expect("selection");
        let domain = crate::read_snapshot::mint_read_domain(&metadata, 41, &schema).unwrap();
        let index = crate::delete_semantics::DeleteCandidateIndex::try_new(
            domain,
            crate::delete_semantics::DeleteObservation::from_manifests([]).unwrap(),
        )
        .unwrap();
        let file = |path: &str, value: Option<Literal>, spec_id: i32| {
            let values = Struct::from_iter([value]);
            let data = crate::delete_semantics::DataFileFact::try_new(
                path,
                crate::delete_semantics::DataSequenceNumber::try_new(1).unwrap(),
                crate::delete_semantics::TypedPartition::bind(spec, &schema, &values).unwrap(),
                1,
                crate::delete_semantics::FileMetrics::default(),
            )
            .unwrap();
            IcebergReadFile {
                path: path.to_string(),
                size: 1,
                record_count: Some(1),
                column_stats: None,
                partition_spec_id: Some(spec_id),
                partition_key: None,
                partition_values: Some(values),
                manifest_path: None,
                first_row_id: None,
                data_sequence_number: Some(1),
                added_snapshot_id: None,
                manifest: Arc::new(DataFileManifestFacts {
                    file_format: DataFileFormat::Parquet,
                    split_offsets: Vec::new(),
                    key_metadata: Vec::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    nan_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                }),
                deletes: index
                    .for_data(&data)
                    .unwrap()
                    .load_view(crate::delete_semantics::StatisticsPolicy::Disabled),
            }
        };
        let snapshot = IcebergReadSnapshot {
            snapshot_id: Some(41),
            files: vec![
                file(
                    "file:///emea.parquet",
                    Some(Literal::string("emea")),
                    spec.spec_id(),
                ),
                file(
                    "file:///apac.parquet",
                    Some(Literal::string("apac")),
                    spec.spec_id(),
                ),
            ],
        };
        (metadata, selection, snapshot)
    }

    #[test]
    fn same_observation_delete_explain_resolves_branch_instead_of_current() {
        use crate::iceberg::spec::{SnapshotReference, SnapshotRetention};

        let (metadata, _, _) = fixture();
        let metadata = metadata
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V3)
            .unwrap()
            .set_ref(
                "dev",
                SnapshotReference::new(41, SnapshotRetention::branch(None, None, None)),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(metadata.current_snapshot_id(), None);
        let (snapshot_id, schema) = super::read_only_delete_ref(&metadata, "dev").unwrap();
        assert_eq!(snapshot_id, Some(41));
        assert_eq!(schema.schema_id(), metadata.current_schema_id());
        assert!(super::read_only_delete_ref(&metadata, "missing").is_err());
    }

    #[test]
    fn exact_target_partition_selection_pins_only_matching_files() {
        let (metadata, selection, snapshot) = fixture();
        validate_mv_target_partition_selection(&metadata, &selection).expect("exact target");
        let pinned = select_mv_target_files(&metadata, &snapshot, &selection).expect("pinned");
        assert_eq!(pinned.len(), 1);
        assert!(pinned.contains("file:///emea.parquet"));
        assert!(!pinned.contains("file:///apac.parquet"));
    }

    #[test]
    fn partition_replacement_source_slice_prunes_complete_to_and_rejects_unaligned_spec() {
        use crate::typed_read::exact_source_slice::IcebergExactSourcePartitionSlice;
        use novarocks_connector_types::{
            ConnectorChangePartitionTransform, ConnectorChangePartitionValue,
        };
        use novarocks_connector_types::{
            ConnectorExactSourcePartitionField, ConnectorExactSourcePartitionSlice,
        };

        let (_executor, _warehouse, boundary, _) =
            super::prepared_source_relation_tests::inventory_fixture();
        let (metadata, selection, snapshot) = fixture();
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let predicate = |transform| {
            ConnectorExactSourcePartitionSlice::try_new(
                vec![ConnectorExactSourcePartitionField {
                    source_field_id: selection.partition_fields()[0]
                        .source_target_field_id()
                        .clone(),
                    transform,
                }],
                vec![vec![ConnectorChangePartitionValue::String("emea".into())]].into(),
            )
            .unwrap()
        };
        let exact = IcebergExactSourcePartitionSlice::prove(
            predicate(ConnectorChangePartitionTransform::Identity),
            &metadata,
            &snapshot.files,
            &context,
        )
        .unwrap();
        assert_eq!(exact.volume().record_count, 1);
        assert_eq!(exact.volume().file_size_in_bytes, 1);
        let schema = projection_schema_for_pinned_snapshot(&metadata, 41).unwrap();
        let name = SchemaTableName::try_new("db", "source").unwrap();
        let handle = pinned_table_handle_with_schema(&name, &metadata, Some(41), schema, None)
            .unwrap()
            .with_exact_source_slice(exact);
        let planned = boundary
            .planned_files_from_observation(
                &handle,
                41,
                snapshot.files.clone(),
                &Constraint::of_summary(TupleDomain::all()),
                &BTreeSet::new(),
                None,
            )
            .unwrap();
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].read_file.path, "file:///emea.parquet");
        let rejected = IcebergExactSourcePartitionSlice::prove(
            predicate(ConnectorChangePartitionTransform::Bucket {
                buckets: 16.try_into().unwrap(),
            }),
            &metadata,
            &snapshot.files,
            &context,
        )
        .unwrap_err();
        assert_eq!(rejected.kind(), ConnectorErrorKind::Unsupported);
    }

    #[test]
    fn partition_selection_and_static_empty_keep_only_matching_files() {
        let (_executor, _warehouse, boundary, _) =
            super::prepared_source_relation_tests::inventory_fixture();
        let (metadata, selection, snapshot) = fixture();
        let name = SchemaTableName::try_new("db", "target").unwrap();
        let schema = projection_schema_for_pinned_snapshot(&metadata, 41).unwrap();
        let pinned = select_mv_target_files(&metadata, &snapshot, &selection).unwrap();
        let partitioned = pinned_table_handle_with_schema(
            &name,
            &metadata,
            Some(41),
            schema.clone(),
            Some(pinned),
        )
        .unwrap()
        .with_mv_partition_selection();
        let planned = boundary
            .planned_files_from_observation(
                &partitioned,
                41,
                snapshot.files.clone(),
                &Constraint::of_summary(TupleDomain::all()),
                &BTreeSet::new(),
                None,
            )
            .unwrap();
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].read_file.path, "file:///emea.parquet");

        let full =
            pinned_table_handle_with_schema(&name, &metadata, Some(41), schema, None).unwrap();
        let planned = boundary
            .planned_files_from_observation(
                &full,
                41,
                snapshot.files,
                &Constraint::of_summary(TupleDomain::none()),
                &BTreeSet::new(),
                None,
            )
            .unwrap();
        assert!(planned.is_empty());
    }

    #[test]
    fn frozen_target_requires_exact_object_snapshot_and_empty_state() {
        let (metadata, selection, _) = fixture();
        assert_eq!(metadata.current_snapshot_id(), None);
        validate_mv_target_pin(&metadata, selection.object_id(), None).unwrap();
        validate_mv_target_pin(&metadata, selection.object_id(), Some(41)).unwrap();
        let missing =
            validate_mv_target_pin(&metadata, selection.object_id(), Some(42)).unwrap_err();
        assert_eq!(missing.kind(), ConnectorErrorKind::NotFound);
        assert!(
            missing
                .to_string()
                .contains("not present in this refs observation")
        );
        let other = ConnectorTableObjectId::try_new(Bytes::from_static(b"other-object")).unwrap();
        assert_eq!(
            validate_mv_target_pin(&metadata, &other, Some(41))
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
        let metadata = metadata
            .into_builder(None)
            .set_ref(
                "main",
                crate::iceberg::spec::SnapshotReference::new(
                    41,
                    crate::iceberg::spec::SnapshotRetention::branch(None, None, None),
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(metadata.current_snapshot_id(), Some(41));
        assert_eq!(
            validate_mv_target_pin(&metadata, selection.object_id(), None)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
        validate_mv_target_pin(&metadata, selection.object_id(), Some(41)).unwrap();
    }

    #[test]
    fn target_partition_selection_rejects_different_object_spec_or_field() {
        let (metadata, selection, _) = fixture();
        let make = |object_id, spec_version, fields| {
            ConnectorMvTargetPartitionSelection::try_new(
                object_id,
                spec_version,
                fields,
                selection.keys().to_vec(),
                selection.snapshot_id(),
            )
            .expect("selection shape")
        };
        let other_object = make(
            novarocks_connector_types::ConnectorTableObjectId::try_new(Bytes::from_static(
                b"different-object",
            ))
            .expect("other object"),
            selection.partition_spec_version().clone(),
            selection.partition_fields().to_vec(),
        );
        assert!(validate_mv_target_partition_selection(&metadata, &other_object).is_err());

        let other_spec = make(
            selection.object_id().clone(),
            Bytes::copy_from_slice(&999_i32.to_le_bytes()),
            selection.partition_fields().to_vec(),
        );
        assert!(validate_mv_target_partition_selection(&metadata, &other_spec).is_err());

        let other_field = make(
            selection.object_id().clone(),
            selection.partition_spec_version().clone(),
            vec![
                novarocks_connector_api::connector::MvExactPartitionField::try_new(
                    Bytes::copy_from_slice(&999_i32.to_be_bytes()),
                    selection.partition_fields()[0]
                        .source_target_field_id()
                        .clone(),
                    MvExactPartitionTransform::Identity,
                )
                .expect("other field"),
            ],
        );
        assert!(validate_mv_target_partition_selection(&metadata, &other_field).is_err());
    }

    #[test]
    fn empty_known_target_partition_selection_pins_no_files() {
        let (metadata, selection, snapshot) = fixture();
        let empty = ConnectorMvTargetPartitionSelection::try_new(
            selection.object_id().clone(),
            selection.partition_spec_version().clone(),
            selection.partition_fields().to_vec(),
            Vec::new(),
            selection.snapshot_id(),
        )
        .expect("empty selection");
        let pinned = select_mv_target_files(&metadata, &snapshot, &empty).expect("pinned empty");
        assert!(pinned.is_empty());
    }

    #[test]
    fn target_partition_selection_abandons_oversized_file_set() {
        let (metadata, selection, mut snapshot) = fixture();
        let seed = snapshot.files.remove(0);
        snapshot.files = (0..=crate::typed_read::table_handle::MAX_PINNED_DATA_FILES)
            .map(|ordinal| {
                let mut file = seed.clone();
                file.path = format!("file:///emea-{ordinal}.parquet");
                file
            })
            .collect();
        assert!(select_mv_target_files(&metadata, &snapshot, &selection).is_none());
    }

    #[test]
    fn historical_or_uncomparable_file_abandons_entire_target_selection() {
        let (metadata, selection, mut snapshot) = fixture();
        snapshot.files[1].partition_spec_id = Some(metadata.default_partition_spec_id() - 1);
        assert!(select_mv_target_files(&metadata, &snapshot, &selection).is_none());

        snapshot.files[1].partition_spec_id = Some(metadata.default_partition_spec_id());
        snapshot.files[1].partition_values = Some(Struct::from_iter([Some(Literal::Primitive(
            PrimitiveLiteral::Binary(vec![1, 2, 3]),
        ))]));
        assert!(select_mv_target_files(&metadata, &snapshot, &selection).is_none());
    }
}

mod manifest_scan_pruning {
    use super::*;
    use crate::read_snapshot::manifest_scan_pruning_tests::{
        pruning_predicate, scan_pruning_table,
    };
    use novarocks_connector_api::connector::read_stack::adapter::{
        TypedConnectorSplitManager, TypedConnectorSplitOpenRequest,
    };

    #[test]
    fn a_disjoint_manifest_is_skipped_only_when_the_predicate_excludes_it() {
        let (executor, _warehouse, template, _) =
            super::prepared_source_relation_tests::inventory_fixture();
        let physical = executor.block_on(scan_pruning_table(3));
        let metadata = physical.metadata();
        let name = SchemaTableName::try_new("db", "t").unwrap();
        let handle = pinned_table_handle_with_schema(
            &name,
            metadata,
            Some(77),
            metadata.current_schema().clone(),
            None,
        )
        .unwrap()
        .with_static_manifest_pruning();
        let predicate = pruning_predicate(&physical);
        let context = template.prepared_source_request_context().unwrap();
        let boundary = Arc::new(template.for_request(context));
        boundary
            .request_pinned_physical_tables
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .insert(name, IcebergPhysicalTable::new(physical.clone()));
        let session =
            ConnectorSession::try_new("q", "u", "UTC", "en_US", std::time::SystemTime::UNIX_EPOCH)
                .unwrap();
        let open = |predicate: TupleDomain<IcebergColumnHandle>| {
            let mut owner = None;
            let future = Arc::clone(&boundary)
                .begin_get_splits(
                    TypedConnectorSplitOpenRequest {
                        session: session.clone(),
                        table: Arc::new(crate::typed_read::IcebergRuntimeRelation::Table(
                            handle.clone(),
                        )),
                        columns: Vec::new(),
                        dynamic_filter_columns: BTreeSet::new(),
                        constraint: Constraint::of_summary(predicate),
                        preparation: None,
                    },
                    &mut owner,
                )
                .unwrap();
            assert!(owner.is_none());
            executor.block_on(future)
        };

        let read = |predicate: &TupleDomain<IcebergColumnHandle>| {
            let mut source = open(predicate.clone()).unwrap();
            let everything = DynamicFilterSnapshot::all_complete();
            let mut files = 0;
            let outcome = loop {
                let batch = futures::executor::block_on(std::future::poll_fn(|cx| {
                    source.poll_next_batch(cx, 64, &everything)
                }));
                match batch {
                    Ok(batch) => {
                        files += batch.splits().len();
                        if batch.no_more_splits() {
                            break Ok(files);
                        }
                    }
                    Err(failure) => break Err(failure),
                }
            };
            source.close().unwrap();
            outcome
        };
        assert_eq!(read(&predicate).unwrap(), 0);
        assert_eq!(read(&TupleDomain::all()).unwrap(), 3);

        executor
            .block_on(physical.file_io().delete("memory:///manifest-0.avro"))
            .unwrap();
        let failure = read(&TupleDomain::all()).unwrap_err();
        assert!(failure.message().contains("load manifest"), "{failure:?}");
        assert_eq!(read(&predicate).unwrap(), 0);
    }
}

mod known_empty_prepared_source {
    use super::*;
    use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorSplitOpenRequest;

    fn request(
        summary: TupleDomain<IcebergColumnHandle>,
    ) -> TypedConnectorSplitOpenRequest<IcebergTypedBoundary> {
        TypedConnectorSplitOpenRequest {
            session: ConnectorSession::try_new(
                "q",
                "u",
                "UTC",
                "en_US",
                std::time::SystemTime::UNIX_EPOCH,
            )
            .unwrap(),
            table: Arc::new(crate::typed_read::IcebergRuntimeRelation::Table(
                super::final_static_facts_tests::table_handle(),
            )),
            columns: Vec::new(),
            dynamic_filter_columns: BTreeSet::new(),
            constraint: Constraint::of_summary(summary),
            preparation: None,
        }
    }
    fn known_empty(
        request: &TypedConnectorSplitOpenRequest<IcebergTypedBoundary>,
    ) -> Result<Option<Box<dyn TypedConnectorSplitSource<IcebergTypedBoundary>>>, ConnectorError>
    {
        known_empty_prepared_table_source(request, IcebergSplitEnumeratorOptions::default())
    }

    #[test]
    fn exact_none_uses_empty_source_but_nonempty_still_requires_the_original_open() {
        let mut request = request(TupleDomain::none());
        let crate::typed_read::IcebergRuntimeRelation::Table(handle) = request.table.as_ref()
        else {
            unreachable!()
        };
        request.dynamic_filter_columns = BTreeSet::from([IcebergColumnHandle::base_column_of(
            &handle.parse_table_schema().unwrap(),
            1,
        )
        .unwrap()]);
        let mut source = known_empty(&request)
            .unwrap()
            .expect("exact None has no read");
        assert_eq!(
            source.dynamic_filter_targets(),
            DynamicFilterTargets::none(),
            "an empty scan has nothing to wait for"
        );
        let batch = source
            .next_batch(1, &DynamicFilterSnapshot::all_complete())
            .unwrap();
        assert!(batch.no_more_splits());
        assert!(batch.into_splits().is_empty());
        source.close().unwrap();
        assert!(
            known_empty(&self::request(TupleDomain::all()))
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn a_scan_limit_can_be_pushed_only_on_the_ordinary_input() {
        use crate::typed_read::IcebergRuntimeRelation;
        use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorReadMetadata;
        let (_executor, _warehouse, boundary, _) =
            prepared_source_relation_tests::inventory_fixture();
        let request = request(TupleDomain::all());
        let IcebergRuntimeRelation::Table(handle) = request.table.as_ref() else {
            unreachable!()
        };
        let offer = |table| {
            boundary
                .apply_limit(&request.session, &IcebergRuntimeRelation::Table(table), 0)
                .unwrap()
        };
        assert!(offer(handle.clone()).is_some());
        assert!(offer(handle.clone().with_mv_content_target()).is_none());
    }

    #[test]
    fn content_target_keeps_its_original_open_even_for_an_empty_summary() {
        let mut request = request(TupleDomain::none());
        let crate::typed_read::IcebergRuntimeRelation::Table(handle) = request.table.as_ref()
        else {
            unreachable!();
        };
        request.table = Arc::new(crate::typed_read::IcebergRuntimeRelation::Table(
            handle.clone().with_mv_content_target(),
        ));
        assert!(known_empty(&request).unwrap().is_none());
    }

    #[test]
    fn known_empty_does_not_hide_the_original_projection_refusal() {
        let mut request = request(TupleDomain::none());
        let crate::typed_read::IcebergRuntimeRelation::Table(handle) = request.table.as_ref()
        else {
            unreachable!();
        };
        let column =
            IcebergColumnHandle::base_column_of(&handle.parse_table_schema().unwrap(), 1).unwrap();
        let assignment = Assignment::try_new("same", column, ConnectorValueType::BigInt).unwrap();
        request.columns = vec![assignment.clone(), assignment];
        let Err(error) = known_empty(&request) else {
            panic!("known-empty read skipped original projection validation");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert_eq!(
            error.message(),
            "connector assignment variables must be unique"
        );
    }
}

mod initial_dynamic_filter_wait {
    use super::*;
    use crate::catalog_config::parse_dynamic_filtering_wait_timeout;
    use novarocks_connector_types::ConnectorValue;
    use std::time::Duration;

    fn session(wait: Option<ConnectorValue>) -> ConnectorSession {
        ConnectorSession::try_new("q", "u", "UTC", "en_US", std::time::SystemTime::UNIX_EPOCH)
            .unwrap()
            .try_with_properties(
                wait.into_iter()
                    .map(|value| ("dynamic_filtering_wait_timeout".into(), value))
                    .collect(),
            )
            .unwrap()
    }
    fn text(wait: &str) -> Option<ConnectorValue> {
        Some(ConnectorValue::Varchar(wait.into()))
    }

    /// A second catalog over the same table, with its own configured wait.
    fn catalog_with_wait(template: &IcebergTypedBoundary, wait: &str) -> IcebergTypedBoundary {
        let mut configuration = template.runtime.control_state().configuration().clone();
        configuration.session.dynamic_filtering_wait_timeout =
            parse_dynamic_filtering_wait_timeout(wait).unwrap();
        IcebergTypedBoundary::new(
            template.binding.clone(),
            template.incarnation,
            template.transaction,
            Arc::new(
                IcebergMetadataContext::try_new(
                    crate::catalog_control::IcebergCatalogControlState::new(configuration),
                    template.runtime.resources().clone(),
                )
                .unwrap(),
            ),
        )
    }

    #[test]
    fn ordinary_sources_request_the_wait_of_their_own_catalog_and_session() {
        let (executor, _warehouse, template, _) =
            prepared_source_relation_tests::inventory_fixture();
        let files = data_files("memory:///table")
            .into_iter()
            .map(|file| (file, 7))
            .collect();
        let physical =
            executor.block_on(crate::read_snapshot::tests::table(vec![files], None, false));
        let metadata = physical.metadata();
        let name = SchemaTableName::try_new("db", "t").unwrap();
        let context = template.prepared_source_request_context().unwrap();
        let slow = catalog_with_wait(&template, "2.5s");
        let open = |catalog: &IcebergTypedBoundary, session, selection: Selection, pinned| {
            let adapter = Arc::new(catalog.for_request_with_pinned_table(
                context.clone(),
                name.clone(),
                IcebergPhysicalTable::new(physical.clone()),
            ))
            .read_runtime_adapter();
            let handle = pinned_table_handle_with_schema(
                &name,
                metadata,
                Some(77),
                metadata.current_schema().clone(),
                pinned,
            )
            .unwrap()
            .with_static_manifest_pruning();
            let (request, _) = selection.request(&adapter, session, &handle, 77);
            executor
                .block_on(adapter.get_splits(request, &mut None))
                .map(|mut source| {
                    let wait = source.dynamic_filter_targets().wait;
                    source.close().unwrap();
                    wait
                })
        };
        let millis = Duration::from_millis;
        for (override_, on_default, on_slow) in [
            // An absent override, as after RESET, uses each catalog's default.
            (None, millis(1_000), millis(2_500)),
            (text("20s"), millis(20_000), millis(20_000)),
            (text("1.5s"), millis(1_500), millis(1_500)),
            (text("499us"), millis(0), millis(0)),
            (text("500us"), millis(1), millis(1)),
            (text("0s"), millis(0), millis(0)),
        ] {
            for (catalog, expected) in [(template.as_ref(), on_default), (&slow, on_slow)] {
                for pinned in [
                    None,
                    Some(
                        IcebergPinnedDataFileSet::try_new(["memory:///table/data/M.parquet"])
                            .unwrap(),
                    ),
                ] {
                    let wait = open(
                        catalog,
                        session(override_.clone()),
                        Selection::Dynamic,
                        pinned,
                    );
                    assert_eq!(wait.unwrap(), expected, "{override_:?}");
                }
            }
        }
        assert_eq!(
            open(&slow, session(text("20s")), Selection::Extremes, None).unwrap(),
            Duration::ZERO,
            "a source without dynamic columns has nothing to wait for"
        );
        for invalid in [
            text("-1s"),
            text("soon"),
            Some(ConnectorValue::BigInt(1_000)),
        ] {
            let error = open(&template, session(invalid), Selection::Dynamic, None).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        }
    }
}

#[test]
fn a_scan_takes_filters_only_for_columns_that_can_leave_out_files() {
    let uuid = |id, name: &str| {
        Arc::new(NestedField::optional(
            id,
            name,
            Type::Primitive(PrimitiveType::Uuid),
        ))
    };
    let schema = Schema::builder()
        .with_fields(vec![
            uuid(1, "plain"),
            uuid(2, "bucketed"),
            uuid(3, "identity"),
            uuid(4, "voided"),
            Arc::new(NestedField::optional(
                5,
                "at",
                Type::Primitive(PrimitiveType::Timestamptz),
            )),
        ])
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(Arc::new(schema.clone()))
        .with_spec_id(0)
        .add_partition_field("bucketed", "b", Transform::Bucket(8))
        .unwrap()
        .add_partition_field("identity", "i", Transform::Identity)
        .unwrap()
        .add_partition_field("voided", "v", Transform::Void)
        .unwrap()
        .build()
        .unwrap();
    let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
        schema,
        spec.into_unbound(),
        crate::iceberg::spec::SortOrder::unsorted_order(),
        "memory:///table".to_string(),
        FormatVersion::V3,
        Default::default(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let schema = metadata.current_schema();
    let handle = pinned_table_handle_with_schema(
        &SchemaTableName::try_new("db", "t").unwrap(),
        &metadata,
        None,
        schema.clone(),
        None,
    )
    .unwrap();
    let columns = |ids: &[i32]| {
        ids.iter()
            .map(|id| IcebergColumnHandle::base_column_of(schema, *id).unwrap())
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        file_selector::prunable_columns(&handle, schema, &columns(&[1, 2, 3, 4, 5])).unwrap(),
        columns(&[2, 3, 5])
    );
}
