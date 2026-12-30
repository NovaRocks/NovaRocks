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

//! From the original SPI request through Avro discovery, split opening and
//! Parquet reads. The row and field-ID expectations do not use the planner.

use super::*;
use crate::iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Literal, ManifestListWriter,
    ManifestWriterBuilder, Struct, Transform,
};
use crate::typed_read::{
    IcebergColumnHandle, IcebergExecutionReadRuntime, IcebergPageSourceProvider,
    IcebergPageSourceProviderOptions, IcebergRuntimeRelation, change_op_column_handle,
};
use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{Field, Schema as ArrowSchema};
use futures::StreamExt;
use novarocks_connector_api::connector::read_stack::{
    Assignment, CompleteAllDynamicFilter, ConnectorReadSourcePreparationRequest as Request,
    DynamicFilter, adapter::TypedConnectorPageSourceProvider, testkit::ConnectorTurnTestControl,
};
use novarocks_connector_api::connector::{
    ConnectorChangeWindowFacts as Facts, ConnectorChangeWindowNotIncrementalReason as Reason,
};
use novarocks_connector_types::{
    ConnectorChangePartitionTransform, ConnectorChangePartitionValue,
    ConnectorExactSourcePartitionField, ConnectorExactSourcePartitionSlice,
    ConnectorReadChangeWindow, ConnectorReadSourceProjection as Projection, ConnectorValueType,
};
use novarocks_fs::{FileCancellation, FileReadContext};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use std::path::Path;

#[derive(Clone, Copy)]
enum Evolution {
    ReaddX(Option<i64>),
    ExpiredReaddX(Option<i64>),
    Compact { rewrite_append: bool },
    MissingAdditions,
    ReaddXAfterOverwrite(Option<i64>),
    Reorder,
    DropKey,
    ActiveKey,
    InvalidDelete,
}

fn write_file(path: &Path, fields: Vec<(&str, i32, ArrayRef)>) -> u64 {
    let schema = Arc::new(ArrowSchema::new(
        fields
            .iter()
            .map(|(name, id, values)| {
                Field::new(*name, values.data_type().clone(), *id != 1).with_metadata(
                    HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())]),
                )
            })
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        fields.into_iter().map(|(_, _, a)| a).collect(),
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    std::fs::metadata(path).unwrap().len()
}

/// Snapshot 102 either appends a new partition or replaces all data and
/// removes the old global equality delete. Only then does Current evolve.
/// Both snapshots keep schema 0.
async fn history(fixture: &Fixture, dir: &Path, evolution: Evolution) {
    let append = matches!(
        evolution,
        Evolution::ReaddX(_)
            | Evolution::ExpiredReaddX(_)
            | Evolution::Compact { .. }
            | Evolution::MissingAdditions
    );
    let x = append || matches!(evolution, Evolution::ReaddXAfterOverwrite(_));
    let id = Arc::new(NestedField::required(
        1,
        "id",
        Type::Primitive(PrimitiveType::Long),
    ));
    let value = Arc::new(if x {
        NestedField::optional(2, "x", Type::Primitive(PrimitiveType::Long))
    } else {
        NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String))
    });
    let schema = Schema::builder()
        .with_fields(vec![id.clone(), value.clone()])
        .build()
        .unwrap();
    let spec = if x {
        PartitionSpec::builder(Arc::new(schema.clone()))
            .add_partition_field("id", "id_part", Transform::Identity)
            .unwrap()
            .build()
            .unwrap()
    } else {
        PartitionSpec::unpartition_spec()
    };
    let base = TableMetadataBuilder::new(
        schema,
        spec.into_unbound(),
        SortOrder::unsorted_order(),
        dir.display().to_string(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let io = &fixture.setup_io;
    let manifest = |snapshot, label| {
        ManifestWriterBuilder::new(
            io.new_output(
                dir.join(format!("{label}-{snapshot}.avro"))
                    .display()
                    .to_string(),
            )
            .unwrap(),
            Some(snapshot),
            base.current_schema().clone(),
            base.default_partition_spec().as_ref().clone(),
        )
    };
    let data_file = |key: i64, delete: bool, rewrite: bool| {
        let path = dir.join(format!(
            "{}-{key}.parquet",
            if rewrite {
                "rewrite"
            } else if delete {
                "delete"
            } else {
                "data"
            }
        ));
        let mut columns: Vec<(&str, i32, ArrayRef)> = Vec::new();
        if !delete {
            columns.push(("id", 1, Arc::new(Int64Array::from(vec![key]))));
        }
        if x {
            columns.push(("x", 2, Arc::new(Int64Array::from(vec![key * 10]))));
        } else {
            let region = if key == 2 { "west" } else { "east" };
            columns.push(("region", 2, Arc::new(StringArray::from(vec![region]))));
        }
        let size = write_file(&path, columns);
        let mut builder = DataFileBuilder::default();
        builder
            .content(if delete {
                DataContentType::EqualityDeletes
            } else {
                DataContentType::Data
            })
            .file_path(path.display().to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(if x {
                Struct::from_iter([Some(Literal::long(key))])
            } else {
                Struct::empty()
            })
            .record_count(1)
            .file_size_in_bytes(size);
        if delete {
            builder.equality_ids(Some(if matches!(evolution, Evolution::InvalidDelete) {
                vec![2, 99]
            } else {
                vec![2]
            }));
        }
        builder.build().unwrap()
    };
    let file = |key, delete| data_file(key, delete, false);
    let mut snapshots = Vec::new();
    let first = file(1, false);
    let mut steps = vec![(101, None, 2), (102, Some(101), 4)];
    if matches!(evolution, Evolution::Compact { .. }) {
        steps.push((103, Some(102), 6));
    }
    let mut appended = None;
    for (snapshot, parent, sequence) in steps {
        let mut data = manifest(snapshot, "data").build_v2_data();
        if snapshot == 101 {
            data.add_file(first.clone(), 1).unwrap();
            if !x {
                data.add_file(file(2, false), 1).unwrap();
            }
        } else if snapshot == 103 {
            data.add_file(data_file(1, false, true), sequence).unwrap();
            if matches!(
                evolution,
                Evolution::Compact {
                    rewrite_append: true
                }
            ) {
                data.add_file(data_file(2, false, true), sequence).unwrap();
            } else {
                data.add_existing_file(appended.take().unwrap(), 102, 4, Some(4))
                    .unwrap();
            }
        } else if append {
            data.add_existing_file(first.clone(), 101, 1, Some(2))
                .unwrap();
            if !matches!(evolution, Evolution::MissingAdditions) {
                let added = file(2, false);
                data.add_file(added.clone(), 4).unwrap();
                appended = Some(added);
            }
        } else {
            for key in 3..=5 {
                data.add_file(file(key, false), 3).unwrap();
            }
        }
        let mut entries = vec![data.write_manifest_file().await.unwrap()];
        if !x && (snapshot == 101 || matches!(evolution, Evolution::ActiveKey)) {
            let mut deletes = manifest(snapshot, "deletes").build_v2_deletes();
            deletes
                .add_file(file(if snapshot == 101 { 1 } else { 3 }, true), sequence)
                .unwrap();
            entries.push(deletes.write_manifest_file().await.unwrap());
        }
        let path = dir
            .join(format!("list-{snapshot}.avro"))
            .display()
            .to_string();
        let mut list = ManifestListWriter::v2(
            io.new_output(&path).unwrap().writer().await.unwrap(),
            snapshot,
            parent,
            sequence,
        );
        list.add_manifests(entries.into_iter()).unwrap();
        list.close().await.unwrap();
        snapshots.push(
            Snapshot::builder()
                .with_snapshot_id(snapshot)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(sequence)
                .with_timestamp_ms(base.last_updated_ms() + sequence)
                .with_manifest_list(path)
                .with_schema_id(0)
                .with_summary(Summary {
                    operation: if snapshot == 103 {
                        Operation::Replace
                    } else if append || x && snapshot == 101 {
                        Operation::Append
                    } else {
                        Operation::Overwrite
                    },
                    additional_properties: HashMap::new(),
                })
                .build(),
        );
    }
    let current = match evolution {
        Evolution::ReaddX(initial)
        | Evolution::ExpiredReaddX(initial)
        | Evolution::ReaddXAfterOverwrite(initial) => {
            let mut field = NestedField::optional(3, "x", Type::Primitive(PrimitiveType::Long));
            if let Some(n) = initial {
                field = field
                    .with_initial_default(Literal::long(n))
                    .with_write_default(Literal::long(n));
            }
            vec![Arc::new(field), id]
        }
        Evolution::Reorder | Evolution::Compact { .. } | Evolution::MissingAdditions => {
            vec![value, id]
        }
        _ => vec![id],
    };
    let mut builder = base.into_builder(None);
    for snapshot in snapshots {
        builder = builder.set_branch_snapshot(snapshot, "main").unwrap();
    }
    if matches!(
        evolution,
        Evolution::ReaddX(Some(_))
            | Evolution::ExpiredReaddX(Some(_))
            | Evolution::ReaddXAfterOverwrite(Some(_))
    ) {
        builder = builder.upgrade_format_version(FormatVersion::V3).unwrap();
    }
    let metadata = builder
        .add_current_schema(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(current)
                .build()
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    for snapshot in [101, 102] {
        assert_eq!(
            metadata.snapshot_by_id(snapshot).unwrap().schema_id(),
            Some(0)
        );
    }
    fixture.observe(|original| {
        *original = serde_json::to_value(&metadata).unwrap();
        if matches!(
            evolution,
            Evolution::Compact { .. } | Evolution::MissingAdditions | Evolution::ExpiredReaddX(_)
        ) {
            for key in ["snapshots", "snapshot-log"] {
                original[key]
                    .as_array_mut()
                    .unwrap()
                    .retain(|row| row["snapshot-id"] != 101);
            }
        }
    });
}

#[derive(Clone, Copy, PartialEq)]
enum Selection {
    Historical,
    Current,
    CurrentWithRefs,
    CurrentSlice,
    Append {
        historical: bool,
        to: i64,
        policy: bool,
        physical: bool,
    },
}

async fn prepare(fixture: &mut Fixture, selection: Selection) -> Result<(), ConnectorError> {
    let ctx = context().with_io_admission(fixture.io.clone());
    let observed = if matches!(
        selection,
        Selection::CurrentWithRefs | Selection::Append { .. }
    ) {
        let connector = &fixture.connector;
        let preparation = connector
            .prepare_table(ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: connector.descriptor.catalog_name.clone(),
                    namespace: "prepared_execution".into(),
                    table: "t".into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: ctx.clone(),
            })
            .await?;
        with_pure_schema_creation(&ctx, |creation| {
            connector
                .create_prepared_table(preparation, creation)
                .map_err(metadata_creation_error)
        })?
    } else {
        prepared_source_fixture_metadata(&fixture.connector, "prepared_execution", &ctx).await
    };
    let current = !matches!(
        selection,
        Selection::Historical
            | Selection::Append {
                historical: true,
                ..
            }
    );
    let to = match selection {
        Selection::Append { to, .. } => to,
        _ => 102,
    };
    let observed = if matches!(
        selection,
        Selection::Append {
            historical: true,
            ..
        }
    ) {
        // Resolve explicit main and use the ordinary SQL projection. Its
        // snapshot ID is also the implicit head, but its schema is historical.
        let connector = &fixture.connector;
        let (refs, _) = connector.observed_read_references(&observed, &ctx)?;
        assert!(
            refs.named_references()
                .iter()
                .any(|r| r.name.as_ref() == "main" && r.snapshot_id == to)
        );
        with_pure_schema_creation(&ctx, |creation| {
            connector
                .create_observed_snapshot(&observed, to, &ctx, creation)
                .map_err(metadata_creation_error)
        })?
    } else {
        observed
    };
    let request = prepared_source_fixture_window(
        &fixture.connector,
        &observed,
        "prepared_execution",
        101,
        to,
    );
    let request = if selection == Selection::CurrentSlice {
        Request::current_at_snapshot(
            request.name().clone(),
            request.observed_table().clone(),
            request.observed_source_facts().clone(),
            request.object_id().clone(),
            102,
            request.to_revision().clone(),
        )
        .with_exact_partition_slice(ConnectorExactSourcePartitionSlice::try_new(
            vec![ConnectorExactSourcePartitionField {
                source_field_id: Bytes::copy_from_slice(&1_i32.to_be_bytes()),
                transform: ConnectorChangePartitionTransform::Identity,
            }],
            vec![vec![ConnectorChangePartitionValue::String("2".into())]].into(),
        )?)?
    } else if current {
        Request::current_change_window(
            request.name().clone(),
            request.observed_table().clone(),
            request.observed_source_facts().clone(),
            request.object_id().clone(),
            ConnectorReadChangeWindow::new(101, to),
            request.from_revision().unwrap().clone(),
            request.to_revision().clone(),
        )
    } else {
        request
    };
    let request = match selection {
        Selection::Append {
            policy, physical, ..
        } => request.with_append_scan(policy, physical)?,
        _ => request,
    };
    fixture.read = prepared_source_fixture_control(&fixture.connector, &ctx);
    let mut owner = None;
    fixture.prepared = fixture
        .read
        .metadata()
        .prepare_source_read(
            &fixture.session,
            &request,
            &fixture.cpu,
            &fixture.original,
            &mut owner,
        )
        .await?;
    assert_eq!(fixture.prepared.request().uses_current_schema(), current);
    Ok(())
}

/// Read id and optionally x. In the delete cases region is intentionally
/// hidden. A zero in the sign slot denotes an ordinary Table projection.
async fn rows(
    fixture: &Fixture,
    projection: Projection,
    x_id: Option<i32>,
) -> Vec<(i64, Option<i64>, i32)> {
    let adapter = fixture.adapter();
    let table = fixture.table(projection);
    let relation = adapter.table(&table).unwrap();
    let schema = match relation {
        IcebergRuntimeRelation::Table(handle) => handle.parse_table_schema().unwrap(),
        IcebergRuntimeRelation::ChangeWindow(window) => {
            let schema = window.parse_table_schema().unwrap();
            for domain in [window.from_read_domain(), window.to_read_domain()] {
                assert_eq!(domain.endpoint().schema().unwrap(), schema);
            }
            schema
        }
        _ => panic!("expected a prepared table or window"),
    };
    let mut columns = vec![
        Assignment::try_new(
            "id",
            IcebergColumnHandle::base_column_of(&schema, 1).unwrap(),
            ConnectorValueType::BigInt,
        )
        .unwrap(),
    ];
    if let Some(id) = x_id {
        assert_eq!(schema.field_by_name("x").unwrap().id, id);
        columns.push(
            Assignment::try_new(
                "x",
                IcebergColumnHandle::base_column_of(&schema, id).unwrap(),
                ConnectorValueType::BigInt,
            )
            .unwrap(),
        );
    }
    let physical = projection == Projection::Delta
        && fixture
            .prepared
            .request()
            .append_scan()
            .is_some_and(|(_, physical)| physical);
    if physical {
        let IcebergRuntimeRelation::ChangeWindow(window) = relation else {
            unreachable!()
        };
        for (name, ty) in [
            ("_file", ConnectorValueType::Varchar),
            ("_pos", ConnectorValueType::BigInt),
        ] {
            let column = window
                .columns()
                .iter()
                .find(|column| column.base_column_identity().name() == name)
                .unwrap();
            columns.push(Assignment::try_new(name, column.clone(), ty).unwrap());
        }
    }
    if projection == Projection::Delta {
        columns.push(
            Assignment::try_new(
                "__change_op",
                change_op_column_handle().unwrap(),
                ConnectorValueType::Integer,
            )
            .unwrap(),
        );
    }
    let runtime = tokio::runtime::Handle::current();
    let provider = IcebergPageSourceProvider::new(
        fixture
            .connector
            .runtime
            .resources()
            .planning_binding()
            .clone(),
        FileReadContext {
            turn: None,
            cancellation: FileCancellation::new(),
            deadline: Some(fixture.original.original_deadline()),
            runtime: Arc::new(TokioFileIoRuntime::new(runtime.clone())),
            io_spawner: Arc::new(TokioFileIoSpawner::new(runtime)),
            range: None,
        },
        IcebergPageSourceProviderOptions::default(),
    );
    let provider: &dyn TypedConnectorPageSourceProvider<IcebergExecutionReadRuntime> = &provider;
    let filter: Arc<dyn DynamicFilter<IcebergColumnHandle>> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));
    let mut owner = None;
    let mut source = fixture
        .opening(projection, fixture.cpu.clone(), &mut owner)
        .await
        .unwrap();
    let mut rows = Vec::new();
    loop {
        let batch = source
            .next_batch(64, &ConnectorReadDynamicFilterSnapshot::all_complete())
            .unwrap();
        let finished = batch.no_more_splits();
        for split in batch.into_splits() {
            let (mut host, turn) = ConnectorTurnTestControl::new();
            host.begin(fixture.original.original_deadline());
            let mut stream = provider
                .create_page_stream(
                    &fixture.session,
                    relation,
                    Some(&crate::typed_read::runtime::IcebergReadExecution::default()),
                    adapter.split(&split).unwrap(),
                    0,
                    &columns,
                    &filter,
                    &turn,
                )
                .unwrap();
            loop {
                host.begin(fixture.original.original_deadline());
                let Some(page) = stream.next().await else {
                    break;
                };
                let (count, arrays) = page.unwrap().into_columns().unwrap();
                let ids = arrays[0].as_any().downcast_ref::<Int64Array>().unwrap();
                let values = x_id.map(|_| arrays[1].as_any().downcast_ref::<Int64Array>().unwrap());
                let signs = (projection == Projection::Delta).then(|| {
                    arrays
                        .last()
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                });
                for i in 0..count {
                    if physical {
                        let path = arrow::util::display::array_value_to_string(
                            arrays[arrays.len() - 3].as_ref(),
                            i,
                        )
                        .unwrap();
                        assert!(path.ends_with("data-2.parquet"), "{path}");
                        assert_eq!(
                            arrays[arrays.len() - 2]
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .value(i),
                            0
                        );
                    }
                    rows.push((
                        ids.value(i),
                        values.filter(|a| a.is_valid(i)).map(|a| a.value(i)),
                        signs.map_or(0, |s| s.value(i)),
                    ));
                }
            }
            stream.close().await.unwrap();
        }
        if finished {
            break;
        }
    }
    fixture.close_source(source, owner, &fixture.cpu).await;
    rows.sort_unstable();
    rows
}

#[test]
fn current_and_historical_windows_with_the_same_endpoints_read_different_field_ids() {
    for initial in [None, Some(7)] {
        let (executor, warehouse, connector) = connector();
        executor.block_on(async {
            let mut source = fixture(&connector).await;
            history(&source, warehouse.path(), Evolution::ReaddX(initial)).await;
            prepare(&mut source, Selection::Historical).await.unwrap();
            assert_eq!(
                rows(&source, Projection::Delta, Some(2)).await,
                [(2, Some(20), 1)]
            );
            prepare(&mut source, Selection::Current).await.unwrap();
            assert!(matches!(
                source.prepared.window_facts(),
                Some(Facts::Difference { .. })
            ));
            let schema = source.prepared.to_metadata().schema().clone();
            assert_eq!(schema.field(0).name(), "x");
            assert!(schema.field(0).is_nullable());
            assert_eq!(
                rows(&source, Projection::From, Some(3)).await,
                [(1, initial, 0)]
            );
            assert_eq!(
                rows(&source, Projection::Delta, Some(3)).await,
                [(2, initial, 1)]
            );
            assert_eq!(
                rows(&source, Projection::To, Some(3)).await,
                [(1, initial, 0), (2, initial, 0)]
            );
            prepare(&mut source, Selection::CurrentSlice).await.unwrap();
            assert_eq!(source.prepared.to_metadata().schema(), &schema);
            assert_eq!(
                source
                    .prepared
                    .exact_partition_slice_volume()
                    .unwrap()
                    .record_count,
                1
            );
            assert_eq!(
                rows(&source, Projection::To, Some(3)).await,
                [(2, initial, 0)]
            );
        });
    }
}

#[test]
fn deleted_and_added_data_files_use_the_same_readded_column_for_both_signs() {
    for initial in [None, Some(7)] {
        let (executor, warehouse, connector) = connector();
        executor.block_on(async {
            let mut source = fixture(&connector).await;
            history(
                &source,
                warehouse.path(),
                Evolution::ReaddXAfterOverwrite(initial),
            )
            .await;
            prepare(&mut source, Selection::Current).await.unwrap();
            assert_eq!(
                rows(&source, Projection::Delta, Some(3)).await,
                [
                    (1, initial, -1),
                    (3, initial, 1),
                    (4, initial, 1),
                    (5, initial, 1)
                ]
            );
        });
    }
}

#[test]
fn covered_refs_history_retains_the_original_current_field_and_default() {
    let (executor, warehouse, connector) = connector();
    executor.block_on(async {
        let mut source = fixture(&connector).await;
        history(&source, warehouse.path(), Evolution::ReaddX(Some(7))).await;
        source.catalog.reads.lock().unwrap().clear();
        prepare(&mut source, Selection::CurrentWithRefs)
            .await
            .unwrap();
        assert_eq!(
            *source.catalog.reads.lock().unwrap(),
            [SnapshotLoading::Refs]
        );
        assert_eq!(
            rows(&source, Projection::Delta, Some(3)).await,
            [(2, Some(7), 1)]
        );
    });
}

#[test]
fn reordered_current_fields_keep_the_hidden_delete_key_for_retractions() {
    let (executor, warehouse, connector) = connector();
    executor.block_on(async {
        let mut source = fixture(&connector).await;
        history(&source, warehouse.path(), Evolution::Reorder).await;
        prepare(&mut source, Selection::Current).await.unwrap();
        assert_eq!(
            source.prepared.to_metadata().schema().field(0).name(),
            "region"
        );
        assert_eq!(rows(&source, Projection::From, None).await, [(2, None, 0)]);
        assert_eq!(
            rows(&source, Projection::Delta, None).await,
            [(2, None, -1), (3, None, 1), (4, None, 1), (5, None, 1)]
        );
    });
}

#[test]
fn only_from_needs_the_dropped_key_so_the_current_receipt_permits_only_to() {
    let (executor, warehouse, connector) = connector();
    executor.block_on(async {
        let mut source = fixture(&connector).await;
        history(&source, warehouse.path(), Evolution::DropKey).await;
        prepare(&mut source, Selection::Historical).await.unwrap();
        assert_eq!(rows(&source, Projection::From, None).await, [(2, None, 0)]);
        prepare(&mut source, Selection::Current).await.unwrap();
        assert_eq!(
            source.prepared.window_facts(),
            Some(&Facts::NotIncremental(Reason::FromProjectionUnavailable {
                from_snapshot_id: 101
            }))
        );
        for projection in [Projection::From, Projection::Delta] {
            assert!(
                source
                    .read
                    .metadata()
                    .project_prepared_source_read(&source.session, &source.prepared, projection,)
                    .is_err()
            );
        }
        assert!(
            source
                .prepared
                .to_metadata()
                .schema()
                .field_with_name("region")
                .is_err()
        );
        assert_eq!(
            rows(&source, Projection::To, None).await,
            [(3, None, 0), (4, None, 0), (5, None, 0)]
        );
        // A real To read failure takes priority over the From-only limitation.
        std::fs::remove_file(warehouse.path().join("list-102.avro")).unwrap();
        assert!(prepare(&mut source, Selection::Current).await.is_err());
        source.original =
            ConnectorOriginalResultScope::from_original(Arc::new(InactiveOpeningScope {
                deadline: source.original.original_deadline(),
                calls: AtomicUsize::new(0),
            }));
        assert_eq!(
            prepare(&mut source, Selection::Current)
                .await
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::Interrupted
        );
    });
}

#[test]
fn active_to_key_and_invalid_historical_key_are_read_errors() {
    for (evolution, expected, kind) in [
        (Evolution::ActiveKey, 2, ConnectorErrorKind::Unsupported),
        (
            Evolution::InvalidDelete,
            99,
            ConnectorErrorKind::CorruptData,
        ),
    ] {
        let (executor, warehouse, connector) = connector();
        executor.block_on(async {
            let mut source = fixture(&connector).await;
            history(&source, warehouse.path(), evolution).await;
            let error = prepare(&mut source, Selection::Current).await.unwrap_err();
            assert_eq!(error.kind(), kind, "{error:?}");
            assert!(
                error
                    .message()
                    .contains(&format!("equality delete field ID {expected}")),
                "{error:?}"
            );
        });
    }
}

#[test]
fn selected_append_projects_delta_and_to_after_the_lower_snapshot_expires() {
    for initial in [None, Some(7)] {
        let (executor, warehouse, connector) = connector();
        executor.block_on(async {
            let mut source = fixture(&connector).await;
            history(&source, warehouse.path(), Evolution::ExpiredReaddX(initial)).await;
            // Append preparation must not reopen the From manifest.
            std::fs::remove_file(warehouse.path().join("list-101.avro")).unwrap();
            for historical in [true, false] {
                source.catalog.reads.lock().unwrap().clear();
                prepare(
                    &mut source,
                    Selection::Append {
                        historical,
                        to: 102,
                        policy: false,
                        physical: false,
                    },
                )
                .await
                .unwrap();
                assert_eq!(
                    *source.catalog.reads.lock().unwrap(),
                    [SnapshotLoading::Refs]
                );
                let (id, first, second) = if historical {
                    (2, Some(10), Some(20))
                } else {
                    (3, initial, initial)
                };
                assert_eq!(
                    rows(&source, Projection::Delta, Some(id)).await,
                    [(2, second, 1)]
                );
                assert_eq!(
                    rows(&source, Projection::To, Some(id)).await,
                    [(1, first, 0), (2, second, 0)]
                );
                assert!(
                    source
                        .read
                        .metadata()
                        .project_prepared_source_read(
                            &source.session,
                            &source.prepared,
                            Projection::From,
                        )
                        .is_err()
                );
            }
        });
    }
}

#[test]
fn append_after_expired_from_keeps_only_the_added_rows_and_pins_the_files() {
    for rewrite_append in [false, true] {
        let (executor, warehouse, connector) = connector();
        executor.block_on(async {
            let mut source = fixture(&connector).await;
            history(
                &source,
                warehouse.path(),
                Evolution::Compact { rewrite_append },
            )
            .await;
            let scan = |physical| Selection::Append {
                historical: false,
                to: 103,
                policy: true,
                physical,
            };
            source.catalog.reads.lock().unwrap().clear();
            prepare(&mut source, scan(true)).await.unwrap();
            assert_eq!(
                *source.catalog.reads.lock().unwrap(),
                [SnapshotLoading::Refs]
            );
            if rewrite_append {
                assert_eq!(
                    source.prepared.window_facts(),
                    Some(&Facts::NotIncremental(Reason::AppendUnavailable {
                        from_snapshot_id: 101
                    }))
                );
                assert_eq!(
                    rows(&source, Projection::To, Some(2)).await,
                    [(1, Some(10), 0), (2, Some(20), 0)]
                );
                prepare(&mut source, scan(false)).await.unwrap();
            }
            let Some(Facts::Difference { volume, .. }) = source.prepared.window_facts() else {
                panic!("expected an append receipt")
            };
            assert_eq!(volume.source_event_rows_upper_bound, 1);
            assert!(
                source
                    .read
                    .metadata()
                    .project_prepared_source_read(
                        &source.session,
                        &source.prepared,
                        Projection::From,
                    )
                    .is_err()
            );
            // Execution must use the same additions that authored the estimate.
            std::fs::remove_file(warehouse.path().join("list-102.avro")).unwrap();
            assert_eq!(
                rows(&source, Projection::Delta, Some(2)).await,
                [(2, Some(20), 1)]
            );
        });
    }
}

#[test]
fn append_request_projects_current_defaults_and_rejects_missing_evidence() {
    let (executor, warehouse, connector) = connector();
    executor.block_on(async {
        let scan = |policy| Selection::Append {
            historical: false,
            to: 102,
            policy,
            physical: false,
        };
        let mut source = fixture(&connector).await;
        history(&source, warehouse.path(), Evolution::ReaddX(Some(7))).await;
        prepare(&mut source, scan(true)).await.unwrap();
        assert_eq!(
            rows(&source, Projection::Delta, Some(3)).await,
            [(2, Some(7), 1)]
        );
        for evolution in [
            Evolution::MissingAdditions,
            Evolution::ReaddXAfterOverwrite(None),
        ] {
            history(&source, warehouse.path(), evolution).await;
            prepare(&mut source, scan(true)).await.unwrap();
            assert_eq!(
                source.prepared.window_facts(),
                Some(&Facts::NotIncremental(Reason::AppendUnavailable {
                    from_snapshot_id: 101
                }))
            );
        }
        prepare(&mut source, scan(false)).await.unwrap();
        assert_eq!(
            rows(&source, Projection::Delta, Some(3)).await,
            [(1, None, -1), (3, None, 1), (4, None, 1), (5, None, 1)]
        );
    });
}

#[test]
fn append_completes_refs_for_a_signed_alternative_only_after_missing_file_proof() {
    let (executor, warehouse, connector) = connector();
    executor.block_on(async {
        let mut source = fixture(&connector).await;
        let scan = Selection::Append {
            historical: false,
            to: 102,
            policy: false,
            physical: false,
        };
        history(&source, warehouse.path(), Evolution::MissingAdditions).await;
        source.catalog.reads.lock().unwrap().clear();
        prepare(&mut source, scan).await.unwrap();
        assert_eq!(
            *source.catalog.reads.lock().unwrap(),
            [SnapshotLoading::Refs, SnapshotLoading::All]
        );
        assert_eq!(
            source.prepared.window_facts(),
            Some(&Facts::NotIncremental(Reason::SnapshotAncestryBroken {
                from_snapshot_id: 101
            }))
        );
        source.catalog.reads.lock().unwrap().clear();
        std::fs::remove_file(warehouse.path().join("data-102.avro")).unwrap();
        assert!(prepare(&mut source, scan).await.is_err());
        assert_eq!(
            *source.catalog.reads.lock().unwrap(),
            [SnapshotLoading::Refs]
        );
    });
}
