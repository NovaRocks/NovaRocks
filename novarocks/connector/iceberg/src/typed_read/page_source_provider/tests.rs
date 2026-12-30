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

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::read_stack::{
    CompleteAllDynamicFilter, ConnectorSplit, ConnectorTableHandle as _, SchemaTableName,
    SourcePage, SplitWeight,
};
use novarocks_connector_types::TupleDomain;
use novarocks_fs::{
    FileCancellation, FileIoRuntime, FileIoSpawner, FileRangeScope, FileRangeService,
    FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner,
};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};

use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use crate::typed_read::runtime::IcebergExecutionReadRuntime;
use crate::typed_read::split::{IcebergFileFormat, IcebergSplit, IcebergSplitParams};
use crate::typed_read::table_handle::{IcebergTableHandle, IcebergTableHandleParams};

use super::*;
use crate::typed_read::test_streams::{DrivenStream, begin_test_turn, connector_test_turn};

#[test]
fn mixed_scans_apply_parquet_block_overrides_only_to_parquet() {
    let overridden = ReaderSizing {
        max_read_rows: NonZeroUsize::MIN,
        max_read_bytes: 1,
    };
    let defaults = crate::file_reader::default_reader_sizing();
    assert_ne!(defaults, overridden);
    assert_eq!(
        data_sizing(IcebergFileFormat::Parquet, overridden),
        overridden
    );
    assert_eq!(data_sizing(IcebergFileFormat::Orc, overridden), defaults);
}

#[test]
fn the_connector_shares_one_footer_cache_and_one_delete_manager() {
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    let file_runtime: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone()));
    let io_spawner: Arc<dyn FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone()));
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::clone(&file_runtime),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::clone(&io_spawner),
    );
    let context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: Some(Instant::now() + Duration::from_secs(60)),
        runtime: file_runtime,
        io_spawner,
        range: None,
    };
    let provider = IcebergPageSourceProvider::new(
        binding,
        context,
        IcebergPageSourceProviderOptions {
            reader_options: FileReaderOptions::default(),
        },
    );

    assert!(provider.footers().is_empty().expect("footer cache"));
    assert_eq!(
        provider.delete_manager().loaded_artifacts().expect("state"),
        0
    );
    assert!(Arc::ptr_eq(provider.footers(), provider.footers()));
    assert!(Arc::ptr_eq(
        provider.delete_manager(),
        provider.delete_manager()
    ));
}

/// A one-row-group Iceberg file with a bad final Arrow hint. Preparation
/// and the promoted page-index reader must retain the real field identity;
/// preparation holds the whole file as the split's input.
fn staged_small_file() -> (
    tokio::runtime::Runtime,
    tempfile::TempDir,
    IcebergPreparedPageSource,
    u64,
) {
    staged_parquet_file(3, false)
}

fn staged_parquet_file(
    rows: i64,
    promote_after_io: bool,
) -> (
    tokio::runtime::Runtime,
    tempfile::TempDir,
    IcebergPreparedPageSource,
    u64,
) {
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("data.parquet");
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.to_owned(), "1".to_owned())]
                .into_iter()
                .collect::<std::collections::HashMap<String, String>>(),
        ),
    ]));
    let file = std::fs::File::create(&path).expect("create data file");
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&arrow_schema), None).expect("parquet writer");
    writer
        .write(
            &RecordBatch::try_new(
                arrow_schema,
                vec![Arc::new(Int64Array::from_iter_values(1..=rows))],
            )
            .expect("batch"),
        )
        .expect("write data");
    writer.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
        parquet::arrow::ARROW_SCHEMA_META_KEY.to_owned(),
        "not-an-arrow-schema".to_owned(),
    ));
    writer.close().expect("close writer");
    let file_size = std::fs::metadata(&path).expect("stat data file").len();
    assert!(file_size < novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .expect("table schema");
    let partition_spec = crate::iceberg::spec::PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .build()
        .expect("partition spec");
    let table = IcebergTableHandle::try_new(IcebergTableHandleParams {
        schema_table_name: SchemaTableName::try_new("sales", "orders").unwrap(),
        snapshot_id: Some(11),
        read_domain: Some(crate::delete_semantics::test_read_domain(
            &schema,
            std::slice::from_ref(&partition_spec),
            11,
        )),
        table_schema_json: serde_json::to_string(&schema).unwrap(),
        spec_id: Some(0),
        partition_spec_jsons: [(0, serde_json::to_string(&partition_spec).unwrap())].into(),
        format_version: 2,
        unenforced_predicate: TupleDomain::all(),
        enforced_predicate: TupleDomain::all(),
        limit: None,
        projected_columns: Default::default(),
        name_mapping_json: None,
        table_location: directory.path().to_string_lossy().to_string(),
        storage_properties: Default::default(),
        pinned_data_files: None,
    })
    .expect("table handle");
    let path = path.to_string_lossy().to_string();
    let split = IcebergSplit::try_new(IcebergSplitParams {
        path,
        start: 0,
        length: file_size as i64,
        file_size: file_size as i64,
        file_record_count: rows,
        file_format: IcebergFileFormat::Parquet,
        partition_spec_id: 0,
        partition_data_json: r#"{"version":1,"values":[]}"#.to_owned(),
        deletes: Vec::new().into(),
        file_statistics_domain: TupleDomain::all(),
        data_sequence_number: Some(3),
        added_snapshot_id: None,
        file_first_row_id: None,
        decryption_data: None,
        split_weight: SplitWeight::STANDARD,
        affinity_key: None,
    })
    .expect("split");
    let file_runtime: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone()));
    let io_spawner: Arc<dyn FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone()));
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        Arc::clone(&io_spawner),
    );
    let context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: Some(Instant::now() + Duration::from_secs(10)),
        runtime: Arc::clone(&file_runtime),
        io_spawner: Arc::clone(&io_spawner),
        range: Some(service.bind(
            FileRangeScope::for_test(1, 0, 1, 2, 0, 3).unwrap(),
            Default::default(),
            Default::default(),
        )),
    };
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        file_runtime,
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        io_spawner,
    );
    use novarocks_connector_api::connector::{ConnectorIoBytes, ConnectorRequestContext};
    let external = ConnectorIoBytes::default();
    let accepted = ConnectorIoBytes::default();
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(60),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_physical_read_bytes(
        accepted.child_with_read_sources(ConnectorIoBytes::default(), external.clone()),
    );
    let binding = binding.for_request(request);
    let provider = IcebergPageSourceProvider::new(
        binding,
        context,
        IcebergPageSourceProviderOptions {
            reader_options: FileReaderOptions {
                enable_parquet_reader_page_index: true,
                ..Default::default()
            },
        },
    );
    let mut prepared = IcebergPreparedPageSource {
        bound_file: None,
        verified: None,
        verification: None,
        sizing: crate::file_reader::default_reader_sizing(),
        table,
        split,
        columns: vec![IcebergColumnHandle::base_column_of(&schema, 1).unwrap()],
        sequence_id: 0,
        access_binding: provider.access_binding.clone(),
        context: provider.context.clone(),
        options: provider.options.clone(),
        parquet_policy: ParquetInterpretationPolicy::DerivedByteRepresentation {
            preserve_top_level_dictionary: true,
        },
        footers: Arc::clone(&provider.footers),
        delete_manager: Arc::clone(&provider.delete_manager),
        phase: FuturePreparationPhase::Unstarted,
        footer: None,
        failure: None,
        control: Arc::new(SuccessorPreparationGroup::new()),
        observed_reclaim_epoch: 0,
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while prepared.advance_stages(file_size) != ConnectorPreparationProgress::Ready {
        if promote_after_io
            && let FuturePreparationPhase::Tail { candidate, .. } = &mut prepared.phase
        {
            while candidate.advance(file_size).unwrap() != ConnectorPreparationProgress::Ready {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            assert_eq!(external.snapshot(), Some(file_size));
            assert_eq!(accepted.snapshot(), Some(0));
            return (runtime, directory, prepared, file_size);
        }
        assert!(
            Instant::now() < deadline,
            "staged preparation did not finish"
        );
        std::thread::yield_now();
    }
    assert!(!promote_after_io);
    assert!(prepared.failure.is_none());
    let footer = prepared.footer.as_ref().expect("prepared footer");
    assert_eq!(
        footer.interpretation_policy(),
        novarocks_fs::ParquetInterpretationPolicy::DerivedByteRepresentation {
            preserve_top_level_dictionary: true
        },
    );
    assert_eq!(footer.physical_columns()[0].field_id(), Some(1));
    assert_eq!(
        footer
            .schema()
            .field(0)
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY),
        Some(&"1".to_owned()),
    );
    let last_hint = footer
        .raw_metadata()
        .file_metadata()
        .key_value_metadata()
        .expect("footer metadata")
        .iter()
        .rfind(|entry| entry.key == parquet::arrow::ARROW_SCHEMA_META_KEY)
        .expect("Arrow hint");
    assert_eq!(last_hint.value.as_deref(), Some("not-an-arrow-schema"));
    assert_eq!(prepared.control.retained_input_bytes(), file_size);
    assert_eq!(external.snapshot(), Some(file_size));
    assert_eq!(
        accepted.snapshot(),
        Some(file_size),
        "footer parsed before promotion"
    );
    (runtime, directory, prepared, file_size)
}

fn ids_of(page: SourcePage) -> Vec<i64> {
    let (_, columns) = page.into_columns().expect("columns");
    columns[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("ids")
        .values()
        .to_vec()
}

#[test]
fn table_changes_rejects_unversioned_date_but_promotes_integer_files() {
    use crate::typed_read::{
        TableChangesChangeType, TableChangesFunctionHandle, TableChangesFunctionHandleParams,
        TableChangesReadIdentity, TableChangesSplit, TableChangesSplitParams,
    };
    use arrow::array::{ArrayRef, Date32Array, Int32Array};
    let (runtime, directory, fixture, _) = staged_small_file();
    for date in [false, true] {
        let (source, target, values): (_, _, ArrayRef) = if date {
            (
                PrimitiveType::Date,
                PrimitiveType::Timestamp,
                Arc::new(Date32Array::from(vec![1])),
            )
        } else {
            (
                PrimitiveType::Int,
                PrimitiveType::Long,
                Arc::new(Int32Array::from(vec![1])),
            )
        };
        let schema = |ty: PrimitiveType| {
            Schema::builder()
                .with_fields([Arc::new(NestedField::required(1, "id", ty.into()))])
                .build()
                .unwrap()
        };
        let end = schema(target);
        let path = directory.path().join(format!("historical-{date}.parquet"));
        let arrow = Arc::new(ArrowSchema::new(vec![
            Field::new("id", values.data_type().clone(), false).with_metadata(
                std::collections::HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_owned(),
                    "1".to_owned(),
                )]),
            ),
        ]));
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), arrow.clone(), None)
                .unwrap();
        writer
            .write(&RecordBatch::try_new(arrow, vec![values]).unwrap())
            .unwrap();
        writer.close().unwrap();
        let size = std::fs::metadata(&path).unwrap().len() as i64;
        let read_identity =
            TableChangesReadIdentity::try_new(uuid::Uuid::from_u128(1), [41; 32], 11, 9).unwrap();
        let handle = TableChangesFunctionHandle::try_new(TableChangesFunctionHandleParams {
            schema_table_name: fixture.table.schema_table_name().clone(),
            table_schema_json: serde_json::to_string(&end).unwrap(),
            name_mapping_json: None,
            read_identity,
        })
        .unwrap();
        let split = TableChangesSplit::try_new(TableChangesSplitParams {
            read_identity,
            change_type: TableChangesChangeType::DeletedFile,
            snapshot_id: 9,
            snapshot_timestamp_millis: 1_700_000_000_123,
            change_ordinal: 2,
            path: path.to_str().unwrap().to_owned(),
            start: 0,
            length: size,
            file_size: size,
            file_record_count: 1,
            file_format: IcebergFileFormat::Parquet,
            partition_spec_id: 0,
            partition_data_json: r#"{"version":1,"values":[]}"#.to_owned(),
            manifest_schema_json: Arc::from(serde_json::to_string(&schema(source)).unwrap()),
            manifest_partition_spec_json: Arc::from(
                serde_json::to_string(&fixture.table.parse_partition_spec(0).unwrap()).unwrap(),
            ),
            decryption_data: None,
            split_weight: SplitWeight::STANDARD,
        })
        .unwrap();
        let columns = [IcebergColumnHandle::base_column_of(&end, 1).unwrap()];
        let (host, turn) = connector_test_turn();
        let stream = create_table_changes_page_stream(
            TableChangesPageSourceRequest {
                handle: &handle,
                split: &split,
                columns: &columns,
                footers: fixture.footers.clone(),
                access_binding: fixture.access_binding.clone(),
                context: fixture.context.clone(),
                cache: None,
                budget: fixture.sizing,
                reader_options: fixture.options.reader_options,
                parquet_policy: fixture.parquet_policy,
                scheduled_split_sequence_id: 0,
            },
            &turn,
        )
        .unwrap();
        let mut stream = DrivenStream::new(&runtime, stream, host);
        if date {
            let error = stream.next_page().unwrap_err();
            assert_eq!(
                error.kind(),
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "{error}"
            );
            assert!(
                error.message().contains("pinned table format version"),
                "{error}"
            );
        } else {
            assert_eq!(ids_of(stream.next_page().unwrap().unwrap()), vec![1]);
        }
        stream.close().unwrap();
    }
}

#[test]
fn table_changes_decodes_two_ranges_and_keeps_their_actual_row_counts() {
    use crate::typed_read::{
        TableChangesChangeType, TableChangesColumnRole as Role, TableChangesFunctionHandle,
        TableChangesFunctionHandleParams, TableChangesReadIdentity, TableChangesSplit,
        TableChangesSplitParams,
    };
    use arrow::array::{FixedSizeBinaryArray, Int32Array, StringViewArray};
    use novarocks_scalar_types::{TemporalCarrier, TemporalMicros, TemporalValue, TimeZoneKey};
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let (runtime, directory, fixture, _) = staged_small_file();
    let path = directory.path().join("historical.parquet");
    let data_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("old_id_name", DataType::Int64, false).with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.to_owned(), "1".to_owned())]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
        ),
    ]));
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        data_schema.clone(),
        None,
    )
    .unwrap();
    for values in [vec![10, 11], vec![12, 13, 14]] {
        let batch = RecordBatch::try_new(
            data_schema.clone(),
            vec![Arc::new(Int64Array::from(values))],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    let parquet_reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let row_groups = parquet_reader.metadata().row_groups();
    assert_eq!(row_groups.len(), 2);
    let column = row_groups[1].column(0);
    let offset = column
        .dictionary_page_offset()
        .unwrap_or(column.data_page_offset());
    let file_size = std::fs::metadata(&path).unwrap().len() as i64;
    let read_identity =
        TableChangesReadIdentity::try_new(uuid::Uuid::from_u128(1), [41; 32], 11, 9).unwrap();
    let source_schema = fixture.table.parse_table_schema().unwrap();
    let make_handle = |read_identity| {
        TableChangesFunctionHandle::try_new(TableChangesFunctionHandleParams {
            schema_table_name: fixture.table.schema_table_name().clone(),
            table_schema_json: fixture.table.table_schema_json().to_owned(),
            name_mapping_json: None,
            read_identity,
        })
        .unwrap()
    };
    let handle = make_handle(read_identity);
    let millis = 1_700_000_000_123_i64;
    let projection = [
        IcebergColumnHandle::base_column_of(&source_schema, 1).unwrap(),
        IcebergColumnHandle::table_changes_column(Role::ChangeType).unwrap(),
        IcebergColumnHandle::table_changes_column(Role::VersionId).unwrap(),
        IcebergColumnHandle::table_changes_column(Role::Timestamp).unwrap(),
        IcebergColumnHandle::table_changes_column(Role::Ordinal).unwrap(),
    ];
    let expected_time = TemporalValue::TimestampWithTimeZone {
        instant: TemporalMicros::new(millis * 1000, 0).unwrap(),
        zone: TimeZoneKey::UTC,
    };
    let TemporalCarrier::ZonedTimestamp(expected_bytes) = expected_time
        .to_carrier(Role::Timestamp.temporal_type().unwrap())
        .unwrap()
    else {
        panic!("timestamp with time zone carrier");
    };
    let make_split = |file: &std::path::Path, start, length| {
        TableChangesSplit::try_new(TableChangesSplitParams {
            read_identity,
            change_type: TableChangesChangeType::DeletedFile,
            snapshot_id: 9,
            snapshot_timestamp_millis: millis,
            change_ordinal: 2,
            path: file.to_str().unwrap().to_owned(),
            start,
            length,
            file_size,
            file_record_count: 5,
            file_format: IcebergFileFormat::Parquet,
            partition_spec_id: 0,
            partition_data_json: r#"{"version":1,"values":[]}"#.to_owned(),
            manifest_schema_json: Arc::from(fixture.table.table_schema_json()),
            manifest_partition_spec_json: Arc::from(
                serde_json::to_string(&fixture.table.parse_partition_spec(0).unwrap()).unwrap(),
            ),
            decryption_data: None,
            split_weight: SplitWeight::STANDARD,
        })
        .unwrap()
    };
    let open = |handle: &TableChangesFunctionHandle,
                split: &TableChangesSplit,
                columns: &[IcebergColumnHandle],
                turn: &ConnectorTurn| {
        create_table_changes_page_stream(
            TableChangesPageSourceRequest {
                handle,
                split,
                columns,
                footers: fixture.footers.clone(),
                access_binding: fixture.access_binding.clone(),
                context: fixture.context.clone(),
                budget: fixture.sizing,
                reader_options: fixture.options.reader_options,
                parquet_policy: fixture.parquet_policy,
                scheduled_split_sequence_id: 0,
            },
            turn,
        )
    };
    for (start, length, expected_ids) in [
        (0, offset, vec![10_i64, 11]),
        (offset, file_size - offset, vec![12, 13, 14]),
    ] {
        let split = make_split(&path, start, length);
        for only_events in [false, true] {
            let (host, turn) = connector_test_turn();
            let columns = if only_events {
                &projection[1..]
            } else {
                &projection[..]
            };
            let stream = open(&handle, &split, columns, &turn).unwrap();
            let mut stream = DrivenStream::new(&runtime, stream, host);
            let mut row_count = 0;
            let mut ids = Vec::<i64>::new();
            while let Some(page) = stream.next_page().unwrap() {
                let (count, arrays) = page.into_columns().unwrap();
                row_count += count;
                let metadata = if only_events {
                    &arrays[..]
                } else {
                    ids.extend(
                        arrays[0]
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values(),
                    );
                    &arrays[1..]
                };
                let kinds = metadata[0]
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let versions = metadata[1].as_any().downcast_ref::<Int64Array>().unwrap();
                let times = metadata[2]
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .unwrap();
                let ordinals = metadata[3].as_any().downcast_ref::<Int32Array>().unwrap();
                for row in 0..count {
                    assert_eq!(kinds.value(row), "delete");
                    assert_eq!(versions.value(row), 9);
                    assert_eq!(times.value(row), expected_bytes);
                    assert_eq!(ordinals.value(row), 2);
                }
            }
            assert_eq!(row_count, expected_ids.len());
            if !only_events {
                assert_eq!(ids, expected_ids);
            }
            stream.close().unwrap();
        }
    }

    let missing = make_split(&directory.path().join("missing.parquet"), 0, file_size);
    use novarocks_connector_types::ConnectorErrorKind;
    for other in [
        TableChangesReadIdentity::try_new(uuid::Uuid::from_u128(2), [41; 32], 11, 9).unwrap(),
        TableChangesReadIdentity::try_new(uuid::Uuid::from_u128(1), [41; 32], 10, 9).unwrap(),
    ] {
        let (_host, turn) = connector_test_turn();
        let error = open(&make_handle(other), &missing, &projection[1..], &turn)
            .err()
            .expect("misdirected event split must fail before building a metadata page");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }
    let (host, turn) = connector_test_turn();
    let stream = open(&handle, &missing, &projection[..1], &turn).unwrap();
    let mut stream = DrivenStream::new(&runtime, stream, host);
    assert_eq!(
        stream.next_page().unwrap_err().kind(),
        ConnectorErrorKind::NotFound
    );
    stream.close().unwrap();
}

#[test]
fn staged_small_file_preparation_parses_on_advance_and_promotes() {
    check_small_file_promotion(false);
}

#[test]
fn promotion_after_tail_io_before_the_next_advance_accepts_the_backing_once() {
    check_small_file_promotion(true);
}

fn check_small_file_promotion(promote_after_io: bool) {
    let (runtime, _directory, prepared, file_size) = staged_parquet_file(3, promote_after_io);
    let accepted = prepared
        .access_binding
        .request_context()
        .unwrap()
        .physical_read_bytes()
        .unwrap()
        .clone();
    let filter: Arc<dyn DynamicFilter<IcebergColumnHandle>> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));
    let (host, turn) = connector_test_turn();
    let stream = <IcebergPreparedPageSource as TypedConnectorPreparedPageSource<
        IcebergExecutionReadRuntime,
    >>::promote(Box::new(prepared), &filter, &turn)
    .expect("promote prepared split");
    let mut source = DrivenStream::new(&runtime, stream, host);
    let mut values = Vec::new();
    while let Some(page) = source.next_page().expect("page") {
        values.extend(ids_of(page));
    }
    assert_eq!(values, vec![1, 2, 3]);
    source.close().expect("close stream");
    assert_eq!(
        accepted.snapshot(),
        Some(file_size),
        "the reader reused the accepted footer backing"
    );
}

#[test]
fn a_stream_promoted_from_a_prepared_split_counts_its_input_from_creation() {
    use futures::StreamExt;

    let (runtime, _directory, prepared, file_size) = staged_small_file();
    let split_bytes = prepared.split.retained_size_in_bytes();
    let filter: Arc<dyn DynamicFilter<IcebergColumnHandle>> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));
    let (mut host, turn) = connector_test_turn();
    let mut stream = <IcebergPreparedPageSource as TypedConnectorPreparedPageSource<
        IcebergExecutionReadRuntime,
    >>::promote(Box::new(prepared), &filter, &turn)
    .expect("promote prepared stream");
    // The input left the preparation with the promotion; the stream holds
    // it, and reports it, before its first poll.
    assert!(
        stream.memory_usage_bytes() >= split_bytes + file_size,
        "a {file_size}-byte input is unaccounted: the stream reports {}",
        stream.memory_usage_bytes()
    );
    let values = runtime.block_on(async {
        let mut values = Vec::new();
        loop {
            begin_test_turn(&mut host);
            match stream.next().await {
                Some(page) => values.extend(ids_of(page.expect("page"))),
                None => break values,
            }
        }
    });
    assert_eq!(values, vec![1, 2, 3]);
    runtime.block_on(stream.close()).expect("close stream");
}

#[test]
fn a_frozen_byte_target_sizes_cold_and_prepared_reads_identically() {
    use novarocks_connector_api::connector::read_stack::Assignment;
    use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorPageSourceProvider;
    use novarocks_connector_types::ConnectorValueType;

    let (runtime, _directory, fixture, file_size) = staged_small_file();
    let provider = IcebergPageSourceProvider::new(
        fixture.access_binding.clone(),
        fixture.context.clone(),
        fixture.options.clone(),
    );
    let provider: &dyn TypedConnectorPageSourceProvider<IcebergExecutionReadRuntime> = &provider;
    let session = ConnectorSession::try_new(
        "q-1",
        "test",
        "UTC",
        "en_US",
        std::time::SystemTime::UNIX_EPOCH,
    )
    .expect("session");
    let mut execution = IcebergReadExecution::default();
    execution.sizing.max_read_bytes = 0;
    let table = IcebergRuntimeRelation::Table(fixture.table.clone());
    let split = IcebergReadSplit::Data(fixture.split.clone());
    let columns = [Assignment::try_new(
        "v_id",
        fixture.columns[0].clone(),
        ConnectorValueType::BigInt,
    )
    .expect("assignment")];
    drop(fixture);
    let filter: Arc<dyn DynamicFilter<IcebergColumnHandle>> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));
    let assert_output = |stream, host| {
        let mut source = DrivenStream::new(&runtime, stream, host);
        for expected_id in 1..=3 {
            let page = source.next_page().expect("read page").expect("one row");
            assert_eq!(ids_of(page), vec![expected_id]);
        }
        assert!(source.next_page().expect("end of stream").is_none());
        source.close().expect("close stream");
    };

    let (host, turn) = connector_test_turn();
    let stream = provider
        .create_page_stream(
            &session,
            &table,
            Some(&execution),
            &split,
            0,
            &columns,
            &filter,
            &turn,
        )
        .expect("cold stream");
    assert_output(stream, host);

    let TypedConnectorPreparationStart::Prepared(mut prepared) = provider
        .prepare_page_source(
            &session,
            &table,
            Some(&execution),
            &split,
            0,
            &columns,
            &filter,
        )
        .expect("prepare the same split")
    else {
        panic!("the Parquet split must support preparation");
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while prepared.advance(file_size).expect("advance preparation")
        != ConnectorPreparationProgress::Ready
    {
        assert!(Instant::now() < deadline, "preparation did not finish");
        std::thread::yield_now();
    }
    assert_eq!(prepared.retained_input_bytes(), file_size);
    let (host, turn) = connector_test_turn();
    let stream = prepared.promote(&filter, &turn).expect("prepared stream");
    assert_output(stream, host);
}

#[test]
fn frozen_read_sizing_reaches_first_parquet_batch() {
    use crate::catalog_config::{
        PARQUET_MAX_READ_BLOCK_ROW_COUNT, PARQUET_MAX_READ_BLOCK_SIZE,
        PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY, PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY,
        parse_catalog_configuration,
    };
    use crate::catalog_control::IcebergCatalogControlState;
    use crate::metadata_context::IcebergMetadataContext;
    use crate::resources::IcebergMetadataResources;
    use crate::testkit::rest_catalog::RestTestCatalog;
    use crate::typed_boundary::IcebergTypedBoundary;
    use crate::wire::read::IcebergReadWireCodec;
    use futures::StreamExt;
    use novarocks_connector_api::connector::ConnectorDecodeContext;
    use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorPageSourceProvider;
    use novarocks_connector_api::connector::read_stack::{Assignment, SessionPropertyValue};
    use novarocks_connector_types::ConnectorReadRelationKind;
    use novarocks_connector_types::ConnectorValueType;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorDecodeLedger,
        ConnectorDecodeLimits, ConnectorEnvelopeHeader, ConnectorName,
    };

    let (runtime, _directory, fixture, file_size) = staged_parquet_file(1024, false);
    let access = fixture.access_binding.clone();
    let file_context = fixture.context.clone();
    let options = fixture.options.clone();
    let table = IcebergRuntimeRelation::Table(fixture.table.clone());
    let split = IcebergReadSplit::Data(fixture.split.clone());
    let columns = [Assignment::try_new(
        "v_id",
        fixture.columns[0].clone(),
        ConnectorValueType::BigInt,
    )
    .unwrap()];
    drop(fixture);
    let warehouse = RestTestCatalog::start();
    let catalog = |name, sizing: Option<(&str, &str)>| {
        let mut properties = warehouse.catalog_properties().to_vec();
        if let Some((max_rows, max_size)) = sizing {
            properties.extend([
                (PARQUET_MAX_READ_BLOCK_ROW_COUNT.into(), max_rows.into()),
                (PARQUET_MAX_READ_BLOCK_SIZE.into(), max_size.into()),
            ]);
        }
        let configuration = parse_catalog_configuration(name, &properties).unwrap();
        let resources = IcebergMetadataResources::new(access.clone(), runtime.handle().clone());
        let metadata = IcebergMetadataContext::try_new(
            IcebergCatalogControlState::new(configuration),
            resources,
        )
        .unwrap();
        let catalog_name = CatalogName::parse(name).unwrap();
        let connector_name = ConnectorName::parse(crate::CONNECTOR_NAME).unwrap();
        let handle = CatalogHandle::new(catalog_name.clone(), CatalogVersion::from_bytes([1; 32]));
        let adapter = Arc::new(IcebergTypedBoundary::new(
            novarocks_connector_types::ConnectorReadBinding::new(
                handle.clone(),
                connector_name.clone(),
            ),
            novarocks_connector_types::testkit::local_connector_binding_epoch(),
            crate::typed_read::HiveTransactionHandle::new(true, [2; 16]),
            Arc::new(metadata),
        ))
        .read_runtime_adapter();
        let header =
            ConnectorEnvelopeHeader::new(connector_name, handle, ConnectorCodecCategory::ReadTable);
        (adapter, header)
    };
    let default = catalog("ice_default", None);
    let output = catalog("ice_rest_parquet_output", Some(("512", "32MB")));
    let session_catalog = catalog("ice_rest_parquet_session", Some(("128", "0B")));
    let filter: Arc<dyn DynamicFilter<IcebergColumnHandle>> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));
    // Steps in iceberg/iceberg_read_block_output_policy. Each row records
    // only the overrides reaching the provider and that step's original oracle.
    for (step, (adapter, header), rows, bytes, sizing, batch_rows) in [
        (3, &default, None, None, (8192, 16 << 20), None),
        (7, &output, None, None, (512, 32 << 20), Some(512)),
        (8, &session_catalog, None, None, (128, 0), Some(1)),
        (10, &output, Some(256), None, (256, 32 << 20), Some(256)),
        (11, &session_catalog, None, None, (128, 0), Some(1)),
        (12, &output, Some(512), Some("1kB"), (512, 1024), Some(128)),
        (13, &output, Some(512), Some("0B"), (512, 0), Some(1)),
        (
            15,
            &session_catalog,
            Some(256),
            Some("1kB"),
            (256, 1024),
            Some(128),
        ),
        (17, &output, None, None, (512, 32 << 20), Some(512)),
        (18, &session_catalog, None, None, (128, 0), Some(1)),
    ] {
        let mut properties =
            novarocks_connector_api::connector::read_stack::ConnectorCatalogSession::new();
        if let Some(rows) = rows {
            properties.insert(
                PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY.into(),
                SessionPropertyValue::Integer(rows),
            );
        }
        if let Some(bytes) = bytes {
            properties.insert(
                PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY.into(),
                SessionPropertyValue::Varchar(bytes.into()),
            );
        }
        let session = ConnectorSession::try_new(
            "q-sizing",
            "test",
            "UTC",
            "en_US",
            std::time::SystemTime::UNIX_EPOCH,
        )
        .unwrap()
        .try_with_properties(properties)
        .unwrap();
        let relation = adapter
            .relation(
                &session,
                ConnectorReadRelationKind::Table,
                adapter.wrap_table(table.clone()),
            )
            .unwrap();
        let frozen = *adapter.read_execution(&relation).unwrap().unwrap();
        assert_eq!(
            (frozen.sizing.max_read_rows, frozen.sizing.max_read_bytes),
            sizing,
            "step {step}: frozen read sizing"
        );
        let payload = IcebergReadWireCodec
            .encode_read_table(&table, frozen)
            .unwrap();
        let mut ledger = ConnectorDecodeLedger::new(
            ConnectorDecodeLimits::try_new(1 << 20, 1 << 20, 1 << 20, 100_000, 64).unwrap(),
        );
        let (table, execution) = IcebergReadWireCodec
            .decode_read_table(
                &payload,
                &mut ConnectorDecodeContext::new(header, &mut ledger),
            )
            .unwrap();
        assert_eq!(execution, frozen, "step {step}: decoded read sizing");

        let mut context = file_context.clone();
        context.deadline = Some(Instant::now() + Duration::from_secs(10));
        let provider = IcebergPageSourceProvider::new(access.clone(), context, options.clone());
        let provider: &dyn TypedConnectorPageSourceProvider<IcebergExecutionReadRuntime> =
            &provider;
        let assert_first =
            |mut stream: OwnedConnectorPageStream,
             mut host: novarocks_connector_api::connector::read_stack::testkit::ConnectorTurnTestControl| {
                begin_test_turn(&mut host);
                let page = runtime
                    .block_on(stream.next())
                    .expect("first data page")
                    .unwrap();
                let batch = stream
                    .first_file_batch()
                    .expect("real Parquet decoder first batch");
                assert_eq!(
                    (batch.max_read_rows, batch.max_read_bytes),
                    (sizing.0 as usize, sizing.1 as u64),
                    "step {step}: Parquet reader input"
                );
                if let Some(rows) = batch_rows {
                    assert_eq!(
                        (batch.reader_batch_rows, batch.decoded_rows),
                        (rows, rows),
                        "step {step}: first batch size"
                    );
                    assert_eq!(
                        ids_of(page),
                        (1..=rows as i64).collect::<Vec<_>>(),
                        "step {step}: first batch values"
                    );
                }
                runtime.block_on(stream.close()).expect("close stream");
            };
        let (host, turn) = connector_test_turn();
        let stream = provider
            .create_page_stream(
                &session,
                &table,
                Some(&execution),
                &split,
                0,
                &columns,
                &filter,
                &turn,
            )
            .expect("cold stream");
        assert_first(stream, host);

        let TypedConnectorPreparationStart::Prepared(mut prepared) = provider
            .prepare_page_source(
                &session,
                &table,
                Some(&execution),
                &split,
                0,
                &columns,
                &filter,
            )
            .unwrap()
        else {
            panic!("step {step}: the Parquet split must support preparation");
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while prepared.advance(file_size).unwrap() != ConnectorPreparationProgress::Ready {
            assert!(
                Instant::now() < deadline,
                "step {step}: preparation did not finish"
            );
            std::thread::yield_now();
        }
        let (host, turn) = connector_test_turn();
        let stream = prepared.promote(&filter, &turn).expect("prepared stream");
        assert_first(stream, host);
    }
}

#[test]
fn the_connector_streams_a_data_split_and_refuses_a_pair_it_cannot_read() {
    use futures::StreamExt;
    use novarocks_connector_api::connector::read_stack::Assignment;
    use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorPageSourceProvider;
    use novarocks_connector_types::ConnectorValueType;

    let (runtime, _directory, prepared, _) = staged_small_file();
    let provider = IcebergPageSourceProvider::new(
        prepared.access_binding.clone(),
        prepared.context.clone(),
        prepared.options.clone(),
    );
    let session = ConnectorSession::try_new(
        "q-1",
        "test",
        "UTC",
        "en_US",
        std::time::SystemTime::UNIX_EPOCH,
    )
    .expect("session");
    let columns = vec![
        Assignment::try_new(
            "v_id",
            prepared.columns[0].clone(),
            ConnectorValueType::BigInt,
        )
        .expect("assignment"),
    ];
    let filter: Arc<dyn DynamicFilter<IcebergColumnHandle>> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));
    let (mut host, turn) = connector_test_turn();
    let open = |table: &IcebergRuntimeRelation, split: &IcebergReadSplit| {
        <IcebergPageSourceProvider as TypedConnectorPageSourceProvider<
            IcebergExecutionReadRuntime,
        >>::create_page_stream(
            &provider,
            &session,
            table,
            Some(&IcebergReadExecution::default()),
            split,
            0,
            &columns,
            &filter,
            &turn,
        )
    };

    let data = IcebergReadSplit::Data(prepared.split.clone());
    let mut stream = open(
        &IcebergRuntimeRelation::Table(prepared.table.clone()),
        &data,
    )
    .expect("a data split opens a stream");
    let values = runtime.block_on(async {
        let mut values = Vec::new();
        loop {
            begin_test_turn(&mut host);
            match stream.next().await {
                Some(page) => values.extend(ids_of(page.expect("page"))),
                None => break values,
            }
        }
    });
    assert_eq!(values, vec![1, 2, 3]);
    runtime.block_on(stream.close()).expect("close stream");

    // A data split named against a system relation is refused, as the
    // page source refuses it, rather than read as something else.
    let reference = crate::typed_read::system_table::IcebergSystemTableReference::try_new(
        crate::typed_read::system_table::IcebergSystemTableReferenceParams {
            schema_table_name: SchemaTableName::try_new("sales", "orders").unwrap(),
            system_table_type: crate::typed_read::system_table::IcebergSystemTableType::Snapshots,
            metadata_file_location: "file:///metadata/00001.metadata.json".to_owned(),
            table_uuid: "7b7e3b8a-6a55-4c8e-9a5c-2b3f0c1d2e3f".to_owned(),
            snapshot_id: None,
        },
    )
    .expect("reference");
    let mismatched = match open(
        &IcebergRuntimeRelation::SystemTable(crate::typed_read::SystemTableScan::empty_for_test(
            reference,
        )),
        &data,
    ) {
        Ok(_) => panic!("a mismatched relation and split open no stream"),
        Err(error) => error,
    };
    assert_eq!(
        mismatched.kind(),
        novarocks_connector_types::ConnectorErrorKind::InvalidRequest
    );
}
