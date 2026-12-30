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

use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{StringArray, StringViewArray};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use novarocks_connector_api::connector::read_stack::testkit::ConnectorTurnTestControl;
use novarocks_connector_api::connector::read_stack::{
    DynamicFilter, OwnedConnectorPageStream, SplitWeight,
};
use novarocks_connector_types::TupleDomain;
use novarocks_connector_types::{Bound, ConnectorErrorKind};
use novarocks_fs::{
    FileCancellation, FileIoRuntime, FileIoSpawner, FileRangeScope, FileRangeService,
    FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner,
};
use parquet::arrow::ArrowWriter;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::properties::WriterProperties;

use super::*;

mod dictionary_output;
mod orc_reads;
mod output_policy;
mod pruning;
use crate::iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Transform, Type};
use crate::typed_read::schema_binding::IcebergMetadataColumn;
use crate::typed_read::split::{
    IcebergDeleteFile, IcebergDeleteFileContent, IcebergDeleteFileParams, IcebergSplitParams,
};
use crate::typed_read::table_handle::{IcebergTableHandle, IcebergTableHandleParams};
use crate::typed_read::test_spawners::{CountingFileIoSpawner, GatedFileIoSpawner};
use crate::typed_read::test_streams::{DrivenStream, begin_test_turn, connector_test_turn};

const ROWS_PER_GROUP: usize = 4;

#[test]
fn table_changes_uses_the_manifest_tuple_when_the_end_schema_promotes_or_drops_a_field() {
    use crate::delete_semantics::TypedPartition;
    use crate::iceberg::spec::PrimitiveLiteral;
    use crate::typed_read::{
        TableChangesChangeType, TableChangesReadIdentity, TableChangesSplitParams,
    };

    let id = NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long));
    let region = |ty| NestedField::optional(3, "region", Type::Primitive(ty));
    let writer = IcebergSchema::builder()
        .with_fields(vec![id.clone().into(), region(PrimitiveType::Int).into()])
        .build()
        .unwrap();
    let spec: PartitionSpec = serde_json::from_str(
        r#"{"spec-id":2,"fields":[{"source-id":3,"field-id":1000,"name":"region","transform":"identity"}]}"#,
    )
    .unwrap();
    let tuple = [Some(Literal::Primitive(PrimitiveLiteral::Int(-7)))]
        .into_iter()
        .collect::<Struct>();
    let encoded = TypedPartition::bind(&spec, &writer, &tuple)
        .unwrap()
        .to_json_string();
    let split = TableChangesSplit::try_new(TableChangesSplitParams {
        read_identity: TableChangesReadIdentity::try_new(
            uuid::Uuid::from_u128(1),
            [42; 32],
            10,
            20,
        )
        .unwrap(),
        change_type: TableChangesChangeType::DeletedFile,
        snapshot_id: 20,
        snapshot_timestamp_millis: 0,
        change_ordinal: 0,
        path: "historical.parquet".into(),
        start: 0,
        length: 12,
        file_size: 12,
        file_record_count: 1,
        file_format: IcebergFileFormat::Parquet,
        partition_spec_id: 2,
        partition_data_json: encoded,
        manifest_schema_json: Arc::from(serde_json::to_string(&writer).unwrap()),
        manifest_partition_spec_json: Arc::from(serde_json::to_string(&spec).unwrap()),
        decryption_data: None,
        split_weight: SplitWeight::STANDARD,
    })
    .unwrap();
    let promoted = IcebergSchema::builder()
        .with_fields(vec![id.clone().into(), region(PrimitiveType::Long).into()])
        .build()
        .unwrap();
    let dropped = IcebergSchema::builder()
        .with_fields(vec![id.into()])
        .build()
        .unwrap();
    let (_, promoted_tuple) = event_partition(&split, &promoted).unwrap();
    let (_, dropped_tuple) = event_partition(&split, &dropped).unwrap();
    assert_eq!(
        promoted_tuple.iter().next().flatten(),
        Some(&Literal::Primitive(PrimitiveLiteral::Long(-7)))
    );
    assert_eq!(dropped_tuple, tuple);
}

fn tokio_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().expect("build Tokio runtime")
}

fn read_context(runtime: &tokio::runtime::Runtime) -> FileReadContext {
    let file_runtime: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone()));
    let io_spawner: Arc<dyn FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone()));
    FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: Some(Instant::now() + Duration::from_secs(60)),
        runtime: file_runtime,
        io_spawner,
        range: None,
    }
}

fn read_binding(runtime: &tokio::runtime::Runtime) -> IcebergReadBinding {
    let file_runtime: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone()));
    let io_spawner: Arc<dyn FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone()));
    IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        file_runtime,
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        io_spawner,
    )
}

fn iceberg_schema() -> IcebergSchema {
    IcebergSchema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "region",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .expect("frozen table schema")
}

fn arrow_file_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.to_owned(), "1".to_owned())]
                .into_iter()
                .collect::<std::collections::HashMap<String, String>>(),
        ),
        Field::new("region", DataType::Utf8, true).with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.to_owned(), "2".to_owned())]
                .into_iter()
                .collect::<std::collections::HashMap<String, String>>(),
        ),
    ]))
}

/// Write `groups * ROWS_PER_GROUP` rows into that many Parquet row groups.
fn write_data_file(path: &Path, groups: usize) -> u64 {
    let schema = arrow_file_schema();
    let file = fs::File::create(path).expect("create data file");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .expect("create parquet writer");
    for group in 0..groups {
        let base = (group * ROWS_PER_GROUP) as i64;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(
                    (0..ROWS_PER_GROUP as i64)
                        .map(|row| base + row)
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    (0..ROWS_PER_GROUP)
                        .map(|row| format!("r{}", base as usize + row))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("build data batch");
        writer.write(&batch).expect("write data batch");
        writer.flush().expect("close row group");
    }
    writer.close().expect("close parquet writer");
    fs::metadata(path).expect("stat data file").len()
}

fn write_large_data_file(path: &Path) -> u64 {
    let schema = arrow_file_schema();
    let file = fs::File::create(path).expect("create data file");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
        .set_compression(parquet::basic::Compression::UNCOMPRESSED)
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .expect("create parquet writer");
    for group in 0..3 {
        let base = (group * ROWS_PER_GROUP) as i64;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(
                    (0..ROWS_PER_GROUP as i64)
                        .map(|row| base + row)
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    (0..ROWS_PER_GROUP)
                        .map(|row| format!("{}{}", base + row as i64, "x".repeat(24 * 1024)))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("build data batch");
        writer.write(&batch).expect("write data batch");
        writer.flush().expect("close row group");
    }
    writer.close().expect("close parquet writer");
    fs::metadata(path).expect("stat data file").len()
}

/// The Arrow schema of a data file that materializes its row lineage.
///
/// This is the shape a rewrite produces: the two reserved field IDs are
/// real Parquet columns alongside the table's own. Both are nullable here
/// because Iceberg declares them optional and a null row means "inherit",
/// which is the half of the rule a required column could never exercise.
fn arrow_row_lineage_file_schema() -> Arc<ArrowSchema> {
    fn with_field_id(field: Field, field_id: i32) -> Field {
        field.with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.to_owned(), field_id.to_string())]
                .into_iter()
                .collect::<std::collections::HashMap<String, String>>(),
        )
    }
    Arc::new(ArrowSchema::new(vec![
        with_field_id(Field::new("id", DataType::Int64, false), 1),
        with_field_id(Field::new("region", DataType::Utf8, true), 2),
        with_field_id(
            Field::new(
                crate::row_lineage_synth::ICEBERG_ROW_ID_COL,
                DataType::Int64,
                true,
            ),
            crate::row_lineage_synth::ICEBERG_RESERVED_FIELD_ID_ROW_ID,
        ),
        with_field_id(
            Field::new(
                crate::row_lineage_synth::ICEBERG_LAST_UPDATED_SEQ_COL,
                DataType::Int64,
                true,
            ),
            crate::row_lineage_synth::ICEBERG_RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER,
        ),
    ]))
}

/// Write one row group whose rows carry the lineage a rewrite preserved.
///
/// The four rows deliberately cover every corner of the rule: both stored,
/// only `_row_id` stored, only `_last_updated_sequence_number` stored, and
/// neither.
fn write_row_lineage_data_file(path: &Path) -> u64 {
    let schema = arrow_row_lineage_file_schema();
    let file = fs::File::create(path).expect("create data file");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .expect("create parquet writer");
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0_i64, 1, 2, 3])),
            Arc::new(StringArray::from(vec!["r0", "r1", "r2", "r3"])),
            Arc::new(Int64Array::from(vec![
                Some(70_i64),
                Some(71),
                Some(72),
                None,
            ])),
            Arc::new(Int64Array::from(vec![Some(1_i64), None, Some(2), None])),
        ],
    )
    .expect("build data batch");
    writer.write(&batch).expect("write data batch");
    writer.close().expect("close parquet writer");
    fs::metadata(path).expect("stat data file").len()
}

/// The byte offset at which each row group's data starts.
fn row_group_offsets(path: &Path) -> Vec<u64> {
    let file = fs::File::open(path).expect("open data file");
    let reader =
        parquet::file::reader::SerializedFileReader::new(file).expect("open parquet footer");
    parquet::file::reader::FileReader::metadata(&reader)
        .row_groups()
        .iter()
        .map(|group| {
            let column = group.column(0);
            let offset = column
                .dictionary_page_offset()
                .unwrap_or_else(|| column.data_page_offset())
                .min(column.data_page_offset());
            u64::try_from(offset).expect("nonnegative row group offset")
        })
        .collect()
}

fn table_handle(schema: &IcebergSchema, partitioned: bool) -> IcebergTableHandle {
    build_table_handle(schema, partitioned, TupleDomain::all())
}

fn table_handle_with_predicate(
    schema: &IcebergSchema,
    predicate: TupleDomain<IcebergColumnHandle>,
) -> IcebergTableHandle {
    build_table_handle(schema, false, predicate)
}

fn build_table_handle(
    schema: &IcebergSchema,
    partitioned: bool,
    predicate: TupleDomain<IcebergColumnHandle>,
) -> IcebergTableHandle {
    versioned_table_handle(schema, partitioned, predicate, 2)
}

fn versioned_table_handle(
    schema: &IcebergSchema,
    partitioned: bool,
    predicate: TupleDomain<IcebergColumnHandle>,
    format_version: i32,
) -> IcebergTableHandle {
    let mut partition_spec_jsons = std::collections::BTreeMap::new();
    let spec = if partitioned {
        crate::iceberg::spec::PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("region", "region", Transform::Identity)
            .expect("identity partition field")
            .build()
            .expect("partition spec")
    } else {
        crate::iceberg::spec::PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .expect("unpartitioned spec")
    };
    partition_spec_jsons.insert(
        0,
        serde_json::to_string(&spec).expect("serialize partition spec"),
    );
    IcebergTableHandle::try_new(IcebergTableHandleParams {
        schema_table_name:
            novarocks_connector_api::connector::read_stack::SchemaTableName::try_new(
                "sales", "orders",
            )
            .expect("schema table name"),
        snapshot_id: Some(11),
        read_domain: Some(crate::delete_semantics::test_read_domain(
            schema,
            std::slice::from_ref(&spec),
            11,
        )),
        table_schema_json: serde_json::to_string(schema).expect("serialize schema"),
        spec_id: Some(0),
        partition_spec_jsons,
        format_version,
        unenforced_predicate: predicate,
        enforced_predicate: TupleDomain::all(),
        limit: None,
        projected_columns: Default::default(),
        name_mapping_json: None,
        table_location: "/tmp/iceberg/orders".to_owned(),
        storage_properties: Default::default(),
        pinned_data_files: None,
    })
    .expect("table handle")
}

struct SplitOptions {
    start: i64,
    length: i64,
    file_size: i64,
    file_record_count: i64,
    format: IcebergFileFormat,
    partition_data_json: String,
    deletes: Vec<IcebergDeleteFile>,
    first_row_id: Option<i64>,
    decryption: Option<ParquetFileDecryptionData>,
}

impl SplitOptions {
    fn whole_file(file_size: u64, records: i64) -> Self {
        Self {
            start: 0,
            length: file_size as i64,
            file_size: file_size as i64,
            file_record_count: records,
            format: IcebergFileFormat::Parquet,
            partition_data_json: r#"{"version":1,"values":[]}"#.to_owned(),
            deletes: Vec::new(),
            first_row_id: None,
            decryption: None,
        }
    }
}

fn build_split(name: &str, options: SplitOptions) -> IcebergSplit {
    build_split_at(name, options, None)
}

fn build_split_at(
    name: &str,
    options: SplitOptions,
    added_snapshot_id: Option<i64>,
) -> IcebergSplit {
    IcebergSplit::try_new(IcebergSplitParams {
        path: name.to_owned(),
        start: options.start,
        length: options.length,
        file_size: options.file_size,
        file_record_count: options.file_record_count,
        file_format: options.format,
        partition_spec_id: 0,
        partition_data_json: options.partition_data_json,
        deletes: options.deletes.into(),
        file_statistics_domain: TupleDomain::all(),
        data_sequence_number: Some(3),
        added_snapshot_id,
        file_first_row_id: options.first_row_id,
        decryption_data: options.decryption,
        split_weight: SplitWeight::STANDARD,
        affinity_key: None,
    })
    .expect("split")
}

struct Harness {
    _runtime: tokio::runtime::Runtime,
    _directory: tempfile::TempDir,
    binding: IcebergReadBinding,
    context: FileReadContext,
    footers: Arc<ParquetFooterCache>,
    delete_manager: Arc<DeleteManager>,
    file_size: u64,
    offsets: Vec<u64>,
    file_name: String,
}

fn harness(groups: usize) -> Harness {
    harness_of(|path| write_data_file(path, groups))
}

/// A harness over a data file this test wrote itself.
fn harness_of(write: impl FnOnce(&Path) -> u64) -> Harness {
    file_harness(write, row_group_offsets)
}

fn file_harness(
    write: impl FnOnce(&Path) -> u64,
    offsets: impl FnOnce(&Path) -> Vec<u64>,
) -> Harness {
    let runtime = tokio_runtime();
    let directory = tempfile::tempdir().expect("temporary directory");
    // A suffix is not a format hint, including when this harness writes ORC.
    let data_path = directory.path().join("data.parquet");
    let file_size = write(&data_path);
    let offsets = offsets(&data_path);
    let context = read_context(&runtime);
    let access_binding = read_binding(&runtime);
    let delete_manager = Arc::new(DeleteManager::new(access_binding.clone(), context.clone()));
    Harness {
        _runtime: runtime,
        _directory: directory,
        binding: access_binding,
        context,
        footers: Arc::new(ParquetFooterCache::new()),
        delete_manager,
        file_size,
        offsets,
        file_name: data_path.to_string_lossy().to_string(),
    }
}

impl Harness {
    /// The split's page stream, driven on the harness runtime.
    fn page_source(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        columns: &[IcebergColumnHandle],
    ) -> Result<DrivenStream<'_>, ConnectorError> {
        self.page_source_with_mode(split, handle, columns, DeleteEvaluationMode::ExcludeDeleted)
    }

    fn page_source_with_mode(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        columns: &[IcebergColumnHandle],
        delete_mode: DeleteEvaluationMode,
    ) -> Result<DrivenStream<'_>, ConnectorError> {
        let opening = Opening {
            delete_mode,
            ..Opening::default()
        };
        self.open_page_source(split, handle, columns, opening)
    }

    fn open_page_source(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        columns: &[IcebergColumnHandle],
        opening: Opening,
    ) -> Result<DrivenStream<'_>, ConnectorError> {
        let relation = IcebergReadRelation::of_table(handle, split.partition_spec_id())?;
        let (host, turn) = connector_test_turn();
        let request = self.request(&relation, split, columns, opening);
        let stream = create_iceberg_page_stream(request, &turn)?;
        Ok(DrivenStream::new(&self._runtime, stream, host))
    }

    fn request<'a>(
        &self,
        relation: &'a IcebergReadRelation,
        split: &'a IcebergSplit,
        columns: &'a [IcebergColumnHandle],
        opening: Opening,
    ) -> IcebergPageSourceRequest<'a> {
        IcebergPageSourceRequest {
            relation,
            split,
            columns,
            delete_manager: Arc::clone(&self.delete_manager),
            delete_mode: opening.delete_mode,
            footers: Arc::clone(&self.footers),
            access_binding: self.binding.clone(),
            context: self.context.clone(),
            budget: ReaderSizing {
                max_read_rows: NonZeroUsize::new(1024).expect("nonzero"),
                max_read_bytes: 8 * 1024 * 1024,
            },
            parquet_policy: SCAN_POLICY,
            reader_options: opening.reader_options,
            scheduled_split_sequence_id: opening.split_sequence_id,
            dynamic_filter: opening.dynamic_filter,
            prepared_input: opening.prepared_input,
            pending_preparation_control: None,
            output_projection: None,
        }
    }
}

const SCAN_POLICY: novarocks_fs::ParquetInterpretationPolicy =
    novarocks_fs::ParquetInterpretationPolicy::DerivedByteRepresentation {
        preserve_top_level_dictionary: false,
    };

/// What a test varies about opening one split.
struct Opening {
    delete_mode: DeleteEvaluationMode,
    reader_options: FileReaderOptions,
    dynamic_filter: Arc<IcebergDynamicFilter>,
    split_sequence_id: u64,
    prepared_input: Option<PreparedFileInput>,
}

impl Default for Opening {
    fn default() -> Self {
        Self {
            delete_mode: DeleteEvaluationMode::ExcludeDeleted,
            reader_options: FileReaderOptions::default(),
            dynamic_filter: no_dynamic_filter(),
            split_sequence_id: 0,
            prepared_input: None,
        }
    }
}

fn drain_ids(source: &mut DrivenStream<'_>) -> Vec<i64> {
    let mut ids = Vec::new();
    while !source.is_finished() {
        let Some(page) = source.next_page().expect("page") else {
            continue;
        };
        let (rows, columns) = page.into_columns().expect("materialize");
        assert_eq!(columns[0].len(), rows);
        let values = columns[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 ids");
        ids.extend(values.values().iter().copied());
    }
    ids
}

/// Drain every page and return the first `count` output columns as i64.
fn drain_i64_columns(source: &mut DrivenStream<'_>, count: usize) -> Vec<Vec<i64>> {
    let mut out = vec![Vec::new(); count];
    while !source.is_finished() {
        let Some(page) = source.next_page().expect("page") else {
            continue;
        };
        let (rows, columns) = page.into_columns().expect("materialize");
        for (ordinal, values) in out.iter_mut().enumerate() {
            let column = columns[ordinal]
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 column");
            assert_eq!(column.len(), rows);
            assert_eq!(column.null_count(), 0, "column {ordinal} reports no nulls");
            values.extend(column.values().iter().copied());
        }
    }
    out
}

/// The handle a scan names a hidden metadata column with. It mirrors what
/// the boundary publishes: typed and NULL-contracted by the column itself.
fn metadata_handle(metadata: IcebergMetadataColumn) -> IcebergColumnHandle {
    IcebergColumnHandle::base_column(&NestedField::new(
        metadata.field_id(),
        metadata.column_name(),
        Type::Primitive(metadata.declared_type()),
        !metadata.nullable(),
    ))
    .expect("metadata column handle")
}

fn id_column(schema: &IcebergSchema) -> Vec<IcebergColumnHandle> {
    vec![IcebergColumnHandle::base_column_of(schema, 1).expect("id handle")]
}

// ------------------------------------------------------ dynamic filtering

/// A dynamic filter a test drives directly.
///
/// It answers exactly what the test tells it to and records every question
/// it was asked, so a test can tell "never consulted" apart from "consulted
/// and kept".
struct TestDynamicFilter {
    covered: std::collections::BTreeSet<IcebergColumnHandle>,
    state: Mutex<TestFilterState>,
    asked: Mutex<Vec<ColumnValueBounds>>,
}

struct TestFilterState {
    /// Row groups whose minimum id is inside this set are impossible.
    rejected_minimums: Vec<i64>,
    /// When set, every row group is impossible.
    reject_everything: bool,
    answer_unknown: bool,
    complete: bool,
}

impl TestDynamicFilter {
    fn new(covered_field_id: i32, schema: &IcebergSchema) -> Arc<Self> {
        let handle = IcebergColumnHandle::base_column_of(schema, covered_field_id).expect("handle");
        Arc::new(Self {
            covered: std::collections::BTreeSet::from([handle]),
            state: Mutex::new(TestFilterState {
                rejected_minimums: Vec::new(),
                reject_everything: false,
                answer_unknown: false,
                complete: false,
            }),
            asked: Mutex::new(Vec::new()),
        })
    }

    fn reject_row_groups_starting_at(&self, minimums: &[i64]) {
        self.state.lock().expect("filter state").rejected_minimums = minimums.to_vec();
    }

    fn reject_everything(&self) {
        self.state.lock().expect("filter state").reject_everything = true;
    }

    fn answer_unknown(&self) {
        self.state.lock().expect("filter state").answer_unknown = true;
    }

    fn questions(&self) -> Vec<ColumnValueBounds> {
        self.asked.lock().expect("asked").clone()
    }
}

impl DynamicFilter<IcebergColumnHandle> for TestDynamicFilter {
    fn columns_covered(&self) -> &std::collections::BTreeSet<IcebergColumnHandle> {
        &self.covered
    }

    fn current_predicate(&self) -> TupleDomain<IcebergColumnHandle> {
        TupleDomain::all()
    }

    fn is_complete(&self) -> bool {
        self.state.lock().expect("filter state").complete
    }

    fn is_awaitable(&self) -> bool {
        false
    }

    fn bounds_may_match(
        &self,
        column: &IcebergColumnHandle,
        bounds: &ColumnValueBounds,
    ) -> BoundsMatch {
        self.asked.lock().expect("asked").push(bounds.clone());
        if !self.covered.contains(column) {
            return BoundsMatch::Unknown;
        }
        let state = self.state.lock().expect("filter state");
        if state.answer_unknown {
            return BoundsMatch::Unknown;
        }
        if state.reject_everything {
            return BoundsMatch::Impossible;
        }
        let Some(ConnectorValue::BigInt(min)) = bounds.min else {
            return BoundsMatch::Unknown;
        };
        if state.rejected_minimums.contains(&min) {
            BoundsMatch::Impossible
        } else {
            BoundsMatch::Possible
        }
    }
}

impl Harness {
    fn page_source_with_filter(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        columns: &[IcebergColumnHandle],
        dynamic_filter: Arc<IcebergDynamicFilter>,
        split_sequence_id: u64,
    ) -> Result<DrivenStream<'_>, ConnectorError> {
        let opening = Opening {
            dynamic_filter,
            split_sequence_id,
            ..Opening::default()
        };
        self.open_page_source(split, handle, columns, opening)
    }
}

fn whole_file_split(harness: &Harness, groups: usize) -> IcebergSplit {
    build_split(
        &harness.file_name,
        SplitOptions::whole_file(harness.file_size, (groups * ROWS_PER_GROUP) as i64),
    )
}

#[test]
fn a_pruned_row_group_is_named_by_its_split_sequence_and_ordinal() {
    let live = LiveDynamicFilter::new(
        Arc::new(
            novarocks_connector_api::connector::read_stack::CompleteAllDynamicFilter::new(
                std::collections::BTreeSet::new(),
            ),
        ) as Arc<IcebergDynamicFilter>,
        41,
    );
    assert_eq!(
        live.row_group(2),
        DynamicFilterRowGroupId {
            scheduled_split_sequence_id: 41,
            row_group_ordinal: 2,
        }
    );
    assert_eq!(live.scheduled_split_sequence_id(), 41);
}

#[test]
fn a_filter_present_before_the_first_row_group_prunes_a_disjoint_one() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    // The first row group holds ids 0..3, so rejecting minimum 0 rejects it.
    filter.reject_row_groups_starting_at(&[0]);
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            7,
        )
        .expect("page source");
    let ids = drain_ids(&mut source);
    // Rows that were never read cannot appear. This page source never drops
    // a row for the dynamic filter, so a missing row group proves a skip.
    assert_eq!(
        ids,
        (ROWS_PER_GROUP as i64..(3 * ROWS_PER_GROUP) as i64).collect::<Vec<_>>()
    );
    assert!(
        filter
            .questions()
            .iter()
            .any(|bounds| bounds.min == Some(ConnectorValue::BigInt(0))),
        "the first row group's own bounds must be the ones judged"
    );
}

#[test]
fn a_filter_arriving_mid_split_prunes_only_the_not_yet_read_row_groups() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            0,
        )
        .expect("page source");

    // The first row group is read while nothing is constrained.
    let first = source
        .next_page()
        .expect("page")
        .expect("the first row group is readable");
    assert_eq!(first.position_count(), ROWS_PER_GROUP);

    // The filter tightens after that row group was already decoded.
    filter.reject_everything();
    let rest = drain_ids(&mut source);
    assert!(
        rest.is_empty(),
        "a filter that arrives mid-split must prune every row group that has not been read"
    );
    assert!(source.is_finished());
}

#[test]
fn a_prepared_successor_is_rechecked_against_a_late_filter() {
    let mut harness = harness_of(write_large_data_file);
    assert!(harness.file_size > novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
    harness.context.range = Some(
        FileRangeService::new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(2).unwrap(),
            Arc::clone(&harness.context.io_spawner),
        )
        .bind(
            FileRangeScope::for_test(1, 0, 1, 2, 0, 3).unwrap(),
            Default::default(),
            Default::default(),
        ),
    );
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            0,
        )
        .expect("page source");
    assert_eq!(
        source
            .next_page()
            .expect("page")
            .expect("first run")
            .position_count(),
        ROWS_PER_GROUP
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let progress = source
            .advance_successor_preparation(2 * 1024 * 1024, 1)
            .expect("prepare next run");
        if progress == ConnectorPreparationProgress::Ready {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "successor preparation did not finish"
        );
        std::thread::yield_now();
    }
    assert!(source.successor_preparation_input_bytes() > 0);
    filter.reject_everything();
    assert!(drain_ids(&mut source).is_empty());
    source.close().expect("drain source and successor");
    assert_eq!(source.successor_preparation_input_bytes(), 0);
}

#[test]
fn an_answer_of_unknown_keeps_every_row_group() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    filter.answer_unknown();
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            0,
        )
        .expect("page source");
    let ids = drain_ids(&mut source);
    assert_eq!(ids, (0..(3 * ROWS_PER_GROUP) as i64).collect::<Vec<_>>());
    assert!(
        !filter.questions().is_empty(),
        "an undecided answer is still an answer that was asked for"
    );
}

#[test]
fn a_covered_column_carries_this_row_groups_own_statistics() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    filter.answer_unknown();
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            0,
        )
        .expect("page source");
    let _ = drain_ids(&mut source);
    let questions = filter.questions();
    let first = questions
        .iter()
        .find(|bounds| bounds.min == Some(ConnectorValue::BigInt(0)))
        .expect("the first row group is judged on its own bounds");
    assert_eq!(first.max, Some(ConnectorValue::BigInt(3)));
    assert_eq!(first.value_count, Some(ROWS_PER_GROUP as u64));
    assert_eq!(first.null_count, Some(0));
    assert!(first.bounds_are_exact);
}

#[test]
fn a_covered_column_absent_from_the_file_is_never_asked_about() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    // Field id 99 exists in no Parquet leaf of this file, so it can never
    // contribute a prune and must never be asked about.
    let absent = IcebergSchema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            99,
            "absent",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .expect("a schema naming a column this file does not have");
    let filter = TestDynamicFilter::new(99, &absent);
    filter.reject_everything();
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            0,
        )
        .expect("page source");
    let ids = drain_ids(&mut source);
    assert_eq!(ids.len(), 3 * ROWS_PER_GROUP);
    assert!(
        filter.questions().is_empty(),
        "a covered column with no leaf in this file is never a question"
    );
}

#[test]
fn a_covered_column_the_scan_does_not_project_still_prunes() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    // `region` is a real column of the file that this scan does not output.
    // Its footer statistics can still prove a row group impossible.
    let filter = TestDynamicFilter::new(2, &schema);
    filter.reject_everything();
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            0,
        )
        .expect("page source");
    assert!(drain_ids(&mut source).is_empty());
}

#[test]
fn an_entirely_pruned_split_reads_no_data() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    filter.reject_everything();
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            3,
        )
        .expect("page source");
    let ids = drain_ids(&mut source);
    assert!(ids.is_empty());
    assert!(source.is_finished());
    assert_eq!(
        source.metrics().completed_bytes,
        0,
        "a split whose every row group is proven impossible opens no reader"
    );
}

#[test]
fn a_closed_scan_reads_no_footer_and_asks_the_filter_nothing() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    let mut source = harness
        .page_source_with_filter(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            0,
        )
        .expect("page source");
    source.close().expect("close");
    assert!(source.is_finished());
    assert!(source.next_page().expect("no page").is_none());
    assert!(
        filter.questions().is_empty(),
        "a closed scan must not consult the filter"
    );
    assert!(
        harness.footers.is_empty().expect("footer cache"),
        "a closed scan must not read a footer"
    );
}

#[cfg(unix)]
#[test]
fn demand_drives_a_suspended_preparations_generation_without_another_head() {
    let runtime = tokio_runtime();
    let mut context = read_context(&runtime);
    let gate = GatedFileIoSpawner::closed(runtime.handle().clone());
    let service = crate::typed_read::test_spawners::route_reads_through(&mut context, gate.clone());
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        context.runtime.clone(),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
        context.io_spawner.clone(),
    );
    let dir = tempfile::tempdir().unwrap();
    let binding = binding.for_disk_test(&dir);
    let path = dir.path().join("data.parquet");
    let size = write_data_file(&path, 1);
    let footers = ParquetFooterCache::new();
    runtime.block_on(async {
        let bind = || {
            footers.bind_data(
                &binding,
                &context,
                path.to_str().unwrap(),
                size,
                Some(([3; 16], 9)),
            )
        };
        let mut speculative = std::pin::pin!(bind());
        assert!(futures::poll!(&mut speculative).is_pending());
        assert_eq!(gate.started(), 1);
        gate.release(1);
        let demand = tokio::time::timeout(Duration::from_secs(5), bind())
            .await
            .expect("no further preparation turn")
            .unwrap();
        assert!(demand.identity().generation().is_some());
        let original = speculative.await.unwrap();
        assert_eq!(original.identity(), demand.identity());
        assert_eq!(gate.started(), 1);
        service.drain().await.unwrap();
    });
}

#[test]
fn footer_cache_keeps_file_identity_and_checks_stop_on_hit() {
    let harness = harness(1);
    let access = harness
        .binding
        .resolve_access(&harness.file_name)
        .expect("access");
    harness
        ._runtime
        .block_on(harness.footers.footer_async(
            &access,
            &harness.context,
            &harness.file_name,
            harness.file_size,
            novarocks_fs::ParquetInterpretationPolicy::SkipArrowHint,
        ))
        .expect("first footer");
    let replacement_size = write_data_file(Path::new(&harness.file_name), 2);
    assert_ne!(replacement_size, harness.file_size);
    harness
        ._runtime
        .block_on(harness.footers.footer_async(
            &access,
            &harness.context,
            &harness.file_name,
            replacement_size,
            novarocks_fs::ParquetInterpretationPolicy::SkipArrowHint,
        ))
        .expect("different identity footer");
    assert_eq!(harness.footers.len().expect("footer count"), 2);

    harness.context.cancellation.cancel();
    let error = harness
        ._runtime
        .block_on(harness.footers.footer_async(
            &access,
            &harness.context,
            &harness.file_name,
            harness.file_size,
            novarocks_fs::ParquetInterpretationPolicy::SkipArrowHint,
        ))
        .expect_err("stopped request cannot use cached footer");
    assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);
}

#[test]
fn a_whole_file_split_reads_every_row_with_absolute_positions() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = build_split(
        &harness.file_name,
        SplitOptions::whole_file(harness.file_size, (3 * ROWS_PER_GROUP) as i64),
    );
    let mut source = harness
        .page_source(&split, &handle, &id_column(&schema))
        .expect("page source");
    let ids = drain_ids(&mut source);
    assert_eq!(ids, (0..(3 * ROWS_PER_GROUP) as i64).collect::<Vec<_>>());
    assert!(source.is_finished());
}

#[test]
fn byte_range_selection_takes_a_row_group_at_the_lower_bound_and_not_at_the_upper() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let records = (3 * ROWS_PER_GROUP) as i64;

    // A range that starts exactly on the second row group's first byte and
    // ends exactly on the third's takes only the second: the range is
    // half-open.
    let start = harness.offsets[1];
    let end = harness.offsets[2];
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            start: start as i64,
            length: (end - start) as i64,
            file_size: harness.file_size as i64,
            file_record_count: records,
            ..SplitOptions::whole_file(harness.file_size, records)
        },
    );
    let mut source = harness
        .page_source(&split, &handle, &id_column(&schema))
        .expect("page source");
    let ids = drain_ids(&mut source);
    assert_eq!(
        ids,
        (ROWS_PER_GROUP as i64..(2 * ROWS_PER_GROUP) as i64).collect::<Vec<_>>(),
        "the row group starting at the exclusive upper bound must not be read"
    );
}

/// `_row_id`: `first_row_id` plus the row's absolute position in its file.
fn row_id_column() -> IcebergColumnHandle {
    IcebergColumnHandle::try_new(
        crate::typed_read::column_handle::IcebergColumnHandleParams {
            base_column_identity: crate::typed_read::column_handle::ColumnIdentity::try_new(
                crate::row_lineage_synth::ICEBERG_RESERVED_FIELD_ID_ROW_ID,
                crate::row_lineage_synth::ICEBERG_ROW_ID_COL,
                crate::typed_read::column_handle::ColumnIdentityCategory::Primitive,
                Vec::new(),
            )
            .expect("identity"),
            base_type_json: "\"long\"".to_owned(),
            field_id_path: Vec::new(),
            type_json: "\"long\"".to_owned(),
            nullable: false,
            comment: None,
        },
    )
    .expect("row id handle")
}

#[test]
fn absolute_row_positions_survive_row_group_pruning() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let records = (3 * ROWS_PER_GROUP) as i64;
    let start = harness.offsets[2];
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            start: start as i64,
            length: (harness.file_size - start) as i64,
            file_size: harness.file_size as i64,
            file_record_count: records,
            first_row_id: Some(1_000),
            ..SplitOptions::whole_file(harness.file_size, records)
        },
    );
    // `_row_id` is `first_row_id + absolute position`, so it proves the
    // positions were not renumbered from the start of the split.
    let mut source = harness
        .page_source(&split, &handle, &[row_id_column()])
        .expect("page source");
    let ids = drain_ids(&mut source);
    assert_eq!(
        ids,
        (1_000 + 2 * ROWS_PER_GROUP as i64..1_000 + 3 * ROWS_PER_GROUP as i64).collect::<Vec<_>>()
    );
}

/// A rewrite preserves row history only if the reader reads it back.
///
/// The data file materializes both reserved row-lineage columns, which is
/// what a rewritten v3 file looks like. Synthesizing over them would report
/// `first_row_id + position` and the rewriting snapshot's own sequence
/// number for every row -- silently claiming that rows the rewrite merely
/// copied had changed. Each column falls back on its own, so a row may
/// inherit one and keep the other.
#[test]
fn a_stored_row_lineage_column_is_read_rather_than_synthesized() {
    let harness = harness_of(write_row_lineage_data_file);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            first_row_id: Some(1_000),
            ..SplitOptions::whole_file(harness.file_size, ROWS_PER_GROUP as i64)
        },
    );
    let mut source = harness
        .page_source(
            &split,
            &handle,
            &[
                metadata_handle(IcebergMetadataColumn::RowId),
                metadata_handle(IcebergMetadataColumn::LastUpdatedSequenceNumber),
            ],
        )
        .expect("page source");
    let columns = drain_i64_columns(&mut source, 2);

    // Rows 0..3 store a `_row_id`; row 3 stores none and inherits
    // `first_row_id + position` = 1000 + 3.
    assert_eq!(columns[0], vec![70, 71, 72, 1_003], "_row_id");
    // Rows 0 and 2 store a sequence number; rows 1 and 3 inherit the data
    // file's own, which `build_split` freezes at 3.
    assert_eq!(
        columns[1],
        vec![1, 3, 2, 3],
        "_last_updated_sequence_number"
    );
}

/// Write one row group of row-lineage columns split into pages of `page_rows`.
fn write_stored_lineage_file(
    path: &Path,
    row_ids: Vec<Option<i64>>,
    sequence_numbers: Vec<Option<i64>>,
    page_rows: usize,
) -> u64 {
    let schema = arrow_row_lineage_file_schema();
    let rows = row_ids.len();
    let file = fs::File::create(path).expect("create data file");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows))
        .set_data_page_row_count_limit(page_rows)
        .set_write_batch_size(page_rows)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .expect("create parquet writer");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from((0..rows as i64).collect::<Vec<_>>())),
            Arc::new(StringArray::from(vec!["r"; rows])),
            Arc::new(Int64Array::from(row_ids)),
            Arc::new(Int64Array::from(sequence_numbers)),
        ],
    )
    .expect("build data batch");
    writer.write(&batch).expect("write data batch");
    writer.close().expect("close parquet writer");
    fs::metadata(path).expect("stat data file").len()
}

/// A file stores a row-lineage value only for the rows that carry one; the
/// others inherit theirs. The stored statistics therefore say nothing about
/// the values a predicate on the column is evaluated against.
#[test]
fn row_lineage_predicates_are_not_judged_by_the_stored_statistics() {
    let at_least = |column: IcebergMetadataColumn, value: i64| {
        let range = novarocks_connector_types::Range::try_new(
            ConnectorValueType::BigInt,
            Bound::Inclusive(ConnectorValue::BigInt(value)),
            Bound::Unbounded,
        )
        .expect("range");
        (
            metadata_handle(column),
            Domain::new(
                novarocks_connector_types::ValueSet::of_ranges(
                    ConnectorValueType::BigInt,
                    vec![range],
                )
                .expect("value set"),
                false,
            ),
        )
    };
    let equal = |column: IcebergMetadataColumn, value: i64| {
        (
            metadata_handle(column),
            Domain::single_value(ConnectorValue::BigInt(value)).expect("domain"),
        )
    };
    let some = |values: &[i64]| values.iter().copied().map(Some).collect::<Vec<_>>();
    // (stored row ids, stored sequence numbers, page rows, predicate, ids)
    let row_group = [some(&[70, 71, 72]), vec![None]].concat();
    let page = [some(&[70, 71, 72]), vec![None], some(&[2_000, 2_001])].concat();
    let cases = [
        (
            row_group,
            vec![None; 4],
            4,
            equal(IcebergMetadataColumn::RowId, 1_003),
            vec![3],
        ),
        (
            page,
            vec![None; 6],
            2,
            at_least(IcebergMetadataColumn::RowId, 1_003),
            vec![3, 4, 5],
        ),
        (
            vec![None; 4],
            vec![None; 4],
            4,
            equal(IcebergMetadataColumn::LastUpdatedSequenceNumber, 3),
            vec![0, 1, 2, 3],
        ),
    ];
    let schema = iceberg_schema();
    let mut lost = Vec::new();
    for (row_ids, sequences, page_rows, (column, domain), expected) in cases {
        let rows = row_ids.len() as i64;
        let harness =
            harness_of(|path| write_stored_lineage_file(path, row_ids, sequences, page_rows));
        let predicate =
            TupleDomain::with_column_domains([(column.clone(), domain)].into_iter().collect())
                .expect("predicate");
        let handle = table_handle_with_predicate(&schema, predicate);
        let columns = [id_column(&schema), vec![column]].concat();
        for whole_file in [true, false] {
            let start = if whole_file { 0 } else { 1 };
            let split = build_split(
                &harness.file_name,
                SplitOptions {
                    start,
                    length: harness.file_size as i64 - start,
                    first_row_id: Some(1_000),
                    ..SplitOptions::whole_file(harness.file_size, rows)
                },
            );
            for page_index in [false, true] {
                let mut source = harness
                    .open_page_source(
                        &split,
                        &handle,
                        &columns,
                        Opening {
                            reader_options: FileReaderOptions {
                                enable_parquet_reader_page_index: page_index,
                                ..FileReaderOptions::default()
                            },
                            ..Opening::default()
                        },
                    )
                    .expect("page source");
                let ids = drain_ids(&mut source);
                if ids != expected {
                    lost.push(format!(
                        "{}: whole_file={whole_file} page_index={page_index} read {ids:?}, expected {expected:?}",
                        columns[1].base_column_identity().name()
                    ));
                }
            }
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

#[test]
fn none_is_not_end_of_stream_and_close_is_idempotent() {
    let harness = harness(1);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = build_split(
        &harness.file_name,
        SplitOptions::whole_file(harness.file_size, ROWS_PER_GROUP as i64),
    );
    let mut source = harness
        .page_source(&split, &handle, &id_column(&schema))
        .expect("page source");

    assert!(!source.is_finished(), "a fresh page source is not finished");
    let first = source.next_page().expect("first page");
    assert!(first.is_some());
    assert!(
        !source.is_finished(),
        "a produced page never terminates the source on its own"
    );
    let second = source.next_page().expect("second call");
    assert!(second.is_none(), "the reader is drained");
    assert!(source.is_finished(), "only is_finished is terminal");

    source.close().expect("close");
    source.close().expect("close is idempotent");
    assert!(source.next_page().expect("after close").is_none());
}

#[test]
fn a_zero_column_scan_still_counts_its_rows() {
    let harness = harness(2);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = build_split(
        &harness.file_name,
        SplitOptions::whole_file(harness.file_size, (2 * ROWS_PER_GROUP) as i64),
    );
    let mut source = harness
        .page_source(&split, &handle, &[])
        .expect("page source");
    let mut positions = 0usize;
    while !source.is_finished() {
        let Some(page) = source.next_page().expect("page") else {
            continue;
        };
        assert_eq!(page.channel_count(), 0, "a zero-column page is legal");
        positions += page.position_count();
    }
    assert_eq!(positions, 2 * ROWS_PER_GROUP);
    assert_eq!(source.metrics().completed_positions, positions as u64);
}

#[test]
fn the_partition_only_fast_path_never_opens_the_data_file() {
    let harness = harness(2);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, true);
    let records = (2 * ROWS_PER_GROUP) as i64;
    let region_value = "x".repeat(400 * 1024);
    let split = build_split(
        "s3://bucket/this/file/does/not/exist.parquet",
        SplitOptions {
            partition_data_json: serde_json::json!({
                "version": 1,
                "values": [{ "string": region_value }]
            })
            .to_string(),
            ..SplitOptions::whole_file(harness.file_size, records)
        },
    );
    let region = IcebergColumnHandle::base_column_of(&schema, 2).expect("region handle");
    let mut source = harness
        .page_source(&split, &handle, &[region])
        .expect("page source");

    let mut positions = 0usize;
    while !source.is_finished() {
        let Some(page) = source.next_page().expect("page") else {
            continue;
        };
        let column = page.block(0).expect("partition constant").clone();
        let regions = column
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("utf8 view constant");
        // The descriptors fit the original output policy with shared backing.
        assert_eq!(page.position_count() as i64, records);
        for row in 0..regions.len() {
            assert_eq!(regions.value(row), region_value);
            assert_eq!(regions.value(row).as_ptr(), regions.value(0).as_ptr());
        }
        positions += page.position_count();
    }
    assert_eq!(
        positions as i64, records,
        "the fast path must account for every record of the file"
    );
    assert!(
        harness.footers.is_empty().expect("footer cache"),
        "the fast path reads no footer at all"
    );
}

#[test]
fn the_partition_only_fast_path_may_emit_zero_column_pages() {
    let mut harness = harness(1);
    let bytes = novarocks_connector_api::connector::ConnectorIoBytes::default();
    let stop = novarocks_resource_api::stop::StopSource::new();
    let request = novarocks_connector_api::connector::ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(10),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request")
    .with_physical_read_bytes(bytes.child());
    harness.binding = harness.binding.for_request(request);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, true);
    let split = build_split(
        "s3://bucket/absent.parquet",
        SplitOptions {
            partition_data_json: r#"{"version":1,"values":[{"string":"emea"}]}"#.to_owned(),
            ..SplitOptions::whole_file(harness.file_size, 7)
        },
    );
    let mut source = harness
        .page_source(&split, &handle, &[])
        .expect("page source");
    let page = source
        .next_page()
        .expect("page")
        .expect("a zero-column page is still a page");
    assert_eq!(page.channel_count(), 0);
    assert_eq!(page.position_count(), 7);
    // A stream reports its end when it is polled again.
    assert!(source.next_page().expect("end of stream").is_none());
    assert!(source.is_finished());
    source.close().expect("close source");
    assert_eq!(source.metrics().completed_positions, 7);
    assert_eq!((bytes.snapshot(), bytes.read_nanos()), (Some(0), Some(0)));
}

#[test]
fn avro_is_rejected_at_page_source_admission() {
    let harness = harness(1);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            format: IcebergFileFormat::Avro,
            ..SplitOptions::whole_file(harness.file_size, ROWS_PER_GROUP as i64)
        },
    );
    let error = harness
        .page_source(&split, &handle, &id_column(&schema))
        .err()
        .expect("unsupported Avro data file");
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn decryption_material_is_rejected_without_leaking_it() {
    let harness = harness(1);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let secret = b"super-secret-key-metadata".to_vec();
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            decryption: Some(
                ParquetFileDecryptionData::try_new(secret.clone(), Vec::new())
                    .expect("decryption material"),
            ),
            ..SplitOptions::whole_file(harness.file_size, ROWS_PER_GROUP as i64)
        },
    );
    let error = harness
        .page_source(&split, &handle, &id_column(&schema))
        .err()
        .expect("modular encryption is not implemented");
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    let rendered = format!("{} {:?}", error.message(), error);
    assert!(
        !rendered.contains("super-secret"),
        "key material must never reach a message: {rendered}"
    );
    // The redacted `Debug` of the material itself is the same guarantee.
    let material =
        ParquetFileDecryptionData::try_new(secret, Vec::new()).expect("decryption material");
    assert!(!format!("{material:?}").contains("super-secret"));
}

#[test]
fn a_delete_closure_adds_a_hidden_suffix_that_is_truncated_after_evaluation() {
    let harness = harness(2);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let records = (2 * ROWS_PER_GROUP) as i64;

    // An equality delete on `region` needs `region` in the page even though
    // the scan only asked for `id`.
    let delete = equality_delete_of(&harness, &["r2", "r5"]);
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            deletes: vec![delete],
            ..SplitOptions::whole_file(harness.file_size, records)
        },
    );
    let mut source = harness
        .page_source(&split, &handle, &id_column(&schema))
        .expect("page source");

    let mut ids = Vec::new();
    while !source.is_finished() {
        let Some(page) = source.next_page().expect("page") else {
            continue;
        };
        assert_eq!(
            page.channel_count(),
            1,
            "the hidden delete suffix must be dropped before the page leaves"
        );
        let (_, columns) = page.into_columns().expect("materialize");
        let values = columns[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 ids");
        ids.extend(values.values().iter().copied());
    }
    assert_eq!(ids, vec![0, 1, 3, 4, 6, 7]);
}

#[test]
fn an_empty_scan_prefix_can_still_evaluate_a_delete_key() {
    let harness = harness(2);
    let schema = iceberg_schema();
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            deletes: vec![equality_delete_of(&harness, &["r2", "r5"])],
            ..SplitOptions::whole_file(harness.file_size, (2 * ROWS_PER_GROUP) as i64)
        },
    );
    let mut source = harness
        .page_source(&split, &table_handle(&schema, false), &[])
        .unwrap();
    let mut rows = 0;
    while let Some(page) = source.next_page().unwrap() {
        assert_eq!(page.channel_count(), 0);
        rows += page.position_count();
    }
    assert_eq!(rows, 6);

    // A constraint on region must not borrow its only copy from the delete keys.
    let region = IcebergColumnHandle::base_column_of(&schema, 2).unwrap();
    let predicate = TupleDomain::with_column_domains(
        [(region, Domain::only_null(ConnectorValueType::Varchar))].into(),
    )
    .unwrap();
    let handle = table_handle_with_predicate(&schema, predicate);
    let mut source = harness.page_source(&split, &handle, &[]).unwrap();
    let error = source.next_page().expect_err("no region assignment");
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    assert!(error.message().contains("constrains field id 2"));
}

fn equality_delete(
    delete_path: &Path,
    record_count: i64,
    equality_field_ids: Vec<i32>,
) -> IcebergDeleteFile {
    IcebergDeleteFile::try_new(IcebergDeleteFileParams {
        partition_spec_id: 0,
        partition_data_json: r#"{"version":1,"values":[]}"#.to_owned(),
        content: IcebergDeleteFileContent::EqualityDeletes,
        path: delete_path.to_string_lossy().to_string(),
        format: IcebergFileFormat::Parquet,
        record_count,
        file_size_in_bytes: fs::metadata(delete_path).expect("stat").len() as i64,
        added_snapshot_id: None,
        equality_field_ids,
        row_position_lower_bound: None,
        row_position_upper_bound: None,
        data_sequence_number: 9,
        content_offset: None,
        content_size_in_bytes: None,
        referenced_data_file: None,
        decryption_data: None,
    })
    .expect("delete descriptor")
}

fn write_equality_delete(path: &Path, regions: &[&str]) {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("region", DataType::Utf8, true).with_metadata(
            [(PARQUET_FIELD_ID_META_KEY.to_owned(), "2".to_owned())]
                .into_iter()
                .collect::<std::collections::HashMap<String, String>>(),
        ),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(regions.to_vec()))],
    )
    .expect("build equality delete batch");
    let file = fs::File::create(path).expect("create delete file");
    let mut writer = ArrowWriter::try_new(file, schema, None).expect("create parquet writer");
    writer.write(&batch).expect("write delete batch");
    writer.close().expect("close parquet writer");
}

#[test]
fn a_bounded_split_records_its_half_open_row_position_window() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let records = (3 * ROWS_PER_GROUP) as i64;
    let start = harness.offsets[1];
    let end = harness.offsets[2];
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            start: start as i64,
            length: (end - start) as i64,
            file_size: harness.file_size as i64,
            file_record_count: records,
            ..SplitOptions::whole_file(harness.file_size, records)
        },
    );
    let mut window = ReaderPageSourceWithRowPositions::default();
    window
        .observe(
            &UInt64Array::from((4_u64..8).collect::<Vec<_>>()),
            "data.parquet",
        )
        .expect("observe");
    assert_eq!(window.start_row_position, Some(4));
    assert_eq!(window.end_row_position, Some(8));
    assert!(
        window
            .observe(&UInt64Array::from(vec![6_u64]), "data.parquet")
            .is_err(),
        "a revisited row position is corrupt"
    );

    let mut source = harness
        .page_source(&split, &handle, &id_column(&schema))
        .expect("page source");
    let _ = drain_ids(&mut source);
}

#[test]
fn row_predicate_values_preserve_int16_and_timestamp_milliseconds() {
    let small: ArrayRef = Arc::new(Int16Array::from(vec![-32_768, 32_767]));
    assert_eq!(
        connector_value_at(&small, ConnectorValueType::SmallInt, 0, "small")
            .expect("smallint value"),
        ConnectorValue::SmallInt(i16::MIN)
    );

    let millis: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![
        -1_704_067_200_123,
        1_704_067_200_123,
    ]));
    assert_eq!(
        connector_value_at(
            &millis,
            ConnectorValueType::TimestampMillis,
            1,
            "created_at",
        )
        .expect("millisecond value"),
        ConnectorValue::TimestampMillis(1_704_067_200_123)
    );
    assert!(
        connector_value_at(
            &millis,
            ConnectorValueType::TimestampMicros,
            0,
            "created_at",
        )
        .is_err()
    );
}

// --- page streams -------------------------------------------------------

impl Harness {
    fn page_stream_with(
        &self,
        split: &IcebergSplit,
        handle: &IcebergTableHandle,
        columns: &[IcebergColumnHandle],
        dynamic_filter: Arc<IcebergDynamicFilter>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, ConnectorError> {
        let relation = IcebergReadRelation::of_table(handle, split.partition_spec_id())?;
        let opening = Opening {
            dynamic_filter,
            ..Opening::default()
        };
        create_iceberg_page_stream(self.request(&relation, split, columns, opening), turn)
    }
}

fn no_dynamic_filter() -> Arc<IcebergDynamicFilter> {
    Arc::new(
        novarocks_connector_api::connector::read_stack::CompleteAllDynamicFilter::new(
            std::collections::BTreeSet::new(),
        ),
    ) as Arc<IcebergDynamicFilter>
}

fn page_ids(page: SourcePage) -> Vec<i64> {
    let (rows, columns) = page.into_columns().expect("materialize");
    assert_eq!(columns[0].len(), rows);
    columns[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int64 ids")
        .values()
        .to_vec()
}

/// Drains a stream on the harness runtime, one host turn per page.
fn drain_stream(
    harness: &Harness,
    stream: &mut OwnedConnectorPageStream,
    host: &mut ConnectorTurnTestControl,
) -> Vec<i64> {
    use futures::StreamExt;
    harness._runtime.block_on(async {
        let mut ids = Vec::new();
        loop {
            begin_test_turn(host);
            match stream.next().await {
                Some(page) => ids.extend(page_ids(page.expect("page"))),
                None => return ids,
            }
        }
    })
}

fn equality_delete_of(harness: &Harness, regions: &[&str]) -> IcebergDeleteFile {
    let delete_path = std::path::Path::new(&harness.file_name)
        .parent()
        .expect("data directory")
        .join("eq-delete.parquet");
    write_equality_delete(&delete_path, regions);
    equality_delete(&delete_path, regions.len() as i64, vec![2])
}

#[test]
fn a_page_stream_reads_the_rows_its_page_source_reads() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let mut source = harness
        .page_source(&split, &handle, &id_column(&schema))
        .expect("page source");
    let expected = drain_ids(&mut source);
    let (mut host, turn) = connector_test_turn();
    let mut stream = harness
        .page_stream_with(
            &split,
            &handle,
            &id_column(&schema),
            no_dynamic_filter(),
            &turn,
        )
        .expect("page stream");
    assert_eq!(drain_stream(&harness, &mut stream, &mut host), expected);
    assert_eq!(expected.len(), 3 * ROWS_PER_GROUP);
    harness
        ._runtime
        .block_on(stream.close())
        .expect("closing a drained stream");

    // A delete closure is judged over the hidden suffix and dropped, in
    // the stream exactly as in the page source.
    let deleted = build_split(
        &harness.file_name,
        SplitOptions {
            deletes: vec![equality_delete_of(&harness, &["r2", "r5"])],
            ..SplitOptions::whole_file(harness.file_size, (3 * ROWS_PER_GROUP) as i64)
        },
    );
    let mut stream = harness
        .page_stream_with(
            &deleted,
            &handle,
            &id_column(&schema),
            no_dynamic_filter(),
            &turn,
        )
        .expect("page stream");
    let ids = drain_stream(&harness, &mut stream, &mut host);
    assert_eq!(
        ids,
        (0..(3 * ROWS_PER_GROUP) as i64)
            .filter(|id| *id != 2 && *id != 5)
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_filter_arriving_mid_split_prunes_the_stream_s_later_row_groups() {
    use futures::StreamExt;

    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let filter = TestDynamicFilter::new(1, &schema);
    let (mut host, turn) = connector_test_turn();
    begin_test_turn(&mut host);
    let mut stream = harness
        .page_stream_with(
            &split,
            &handle,
            &id_column(&schema),
            Arc::clone(&filter) as Arc<IcebergDynamicFilter>,
            &turn,
        )
        .expect("page stream");
    let first = harness
        ._runtime
        .block_on(stream.next())
        .expect("a page")
        .expect("the first row group is readable");
    assert_eq!(first.position_count(), ROWS_PER_GROUP);
    filter.reject_everything();
    assert!(
        drain_stream(&harness, &mut stream, &mut host).is_empty(),
        "a filter that arrives mid-split prunes every row group not yet read"
    );
}

#[test]
fn an_expired_turn_cooperates_while_a_split_filters_all_rows() {
    use futures::StreamExt;

    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let regions = (0..3 * ROWS_PER_GROUP)
        .map(|id| format!("r{id}"))
        .collect::<Vec<_>>();
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            deletes: vec![equality_delete_of(
                &harness,
                &regions.iter().map(String::as_str).collect::<Vec<_>>(),
            )],
            ..SplitOptions::whole_file(harness.file_size, (3 * ROWS_PER_GROUP) as i64)
        },
    );
    let (mut host, turn) = connector_test_turn();
    let mut stream = harness
        .page_stream_with(
            &split,
            &handle,
            &id_column(&schema),
            no_dynamic_filter(),
            &turn,
        )
        .expect("page stream");
    // The expired turn forces each original cooperation point to give
    // back control. The next poll resumes that point exactly once.
    let total = (3 * ROWS_PER_GROUP) as u64;
    let mut seen_while_running = false;
    harness._runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(30),
            std::future::poll_fn(|cx| {
                host.begin(Instant::now());
                let polled = stream.poll_next_unpin(cx);
                let rows = stream.metrics().completed_positions;
                seen_while_running |= polled.is_pending() && rows > 0 && rows < total;
                polled.map(|page| {
                    if let Some(page) = page {
                        panic!(
                            "every row is deleted, got {:?}",
                            page.map(|page| page.position_count())
                        );
                    }
                })
            }),
        )
        .await
        .expect("the stream ends");
    });
    let yields = host.observation().yields();
    assert!(
        yields >= 3,
        "all-deleted batches must still cooperate, saw {yields}"
    );
    // Delivered rows count before deletes, also when the scan stops midway.
    assert!(seen_while_running);
    assert_eq!(stream.metrics().completed_positions, total);
}

#[test]
fn closing_a_stream_leaves_its_held_read_to_the_range_service() {
    use futures::StreamExt;

    let mut harness = harness_of(write_large_data_file);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let spawner = Arc::new(GatedFileIoSpawner {
        handle: harness._runtime.handle().clone(),
        gate: Arc::clone(&gate),
        started: std::sync::atomic::AtomicUsize::new(0),
    });
    harness.context.range = Some(
        FileRangeService::new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(8).unwrap(),
            spawner.clone() as Arc<dyn FileIoSpawner>,
        )
        .bind(
            FileRangeScope::for_test(1, 0, 1, 2, 0, 3).unwrap(),
            Default::default(),
            Default::default(),
        ),
    );
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let (mut host, turn) = connector_test_turn();
    begin_test_turn(&mut host);
    let mut stream = harness
        .page_stream_with(
            &split,
            &handle,
            &id_column(&schema),
            no_dynamic_filter(),
            &turn,
        )
        .expect("page stream");
    // Let the footer through (its tail, then its metadata) and hold the
    // first data read.
    gate.add_permits(2);
    harness._runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while spawner.started.load(std::sync::atomic::Ordering::SeqCst) < 3 {
                assert!(futures::poll!(stream.next()).is_pending());
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the first data read is in flight");
    });
    let service = harness.context.range.as_ref().unwrap().service().clone();
    let closed = {
        let _context = harness._runtime.enter();
        stream.close()
    };
    harness._runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .expect("split closed while its read remains held")
            .expect("clean close");
        let mut drain = Box::pin(service.drain());
        assert!(
            futures::poll!(drain.as_mut()).is_pending(),
            "the file future still owns its slot"
        );
        assert!(!harness.context.cancellation.is_cancelled());
        gate.add_permits(64);
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .unwrap()
            .unwrap();
    });
}

/// Routes a harness's data and delete reads through a range service whose
/// every file task is spawned by `spawner`.
fn route_through(harness: &mut Harness, spawner: Arc<dyn FileIoSpawner>) {
    harness.context.io_spawner = Arc::clone(&spawner);
    harness.context.range = Some(
        FileRangeService::new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(2).unwrap(),
            NonZeroUsize::new(8).unwrap(),
            spawner,
        )
        .bind(
            FileRangeScope::for_test(1, 0, 1, 2, 0, 3).unwrap(),
            Default::default(),
            Default::default(),
        ),
    );
    harness.delete_manager = Arc::new(DeleteManager::new(
        harness.binding.clone(),
        harness.context.clone(),
    ));
}

#[test]
fn each_open_phase_of_a_stream_waits_on_its_own_read() {
    use futures::StreamExt;

    let mut harness = harness_of(write_large_data_file);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let spawner = Arc::new(GatedFileIoSpawner {
        handle: harness._runtime.handle().clone(),
        gate: Arc::clone(&gate),
        started: std::sync::atomic::AtomicUsize::new(0),
    });
    route_through(&mut harness, spawner.clone());
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    // The large file's region of row 1, so the delete phase has a row to
    // remove.
    let region = format!("1{}", "x".repeat(24 * 1024));
    let split = build_split(
        &harness.file_name,
        SplitOptions {
            deletes: vec![equality_delete_of(&harness, &[&region])],
            ..SplitOptions::whole_file(harness.file_size, (3 * ROWS_PER_GROUP) as i64)
        },
    );
    let (mut host, turn) = connector_test_turn();
    begin_test_turn(&mut host);
    let mut stream = harness
        .page_stream_with(
            &split,
            &handle,
            &id_column(&schema),
            no_dynamic_filter(),
            &turn,
        )
        .expect("page stream");
    let started = || spawner.started.load(std::sync::atomic::Ordering::SeqCst);
    let ids = harness._runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(60), async {
            let mut ids = Vec::new();
            let mut released = 0;
            loop {
                match futures::poll!(stream.next()) {
                    std::task::Poll::Ready(Some(page)) => ids.extend(page_ids(page.expect("page"))),
                    std::task::Poll::Ready(None) => return (ids, released),
                    std::task::Poll::Pending => {
                        // A pending stream waits on the one read it
                        // holds, on a read already let through, or on
                        // its split's exit -- never on two held reads.
                        if started() > released {
                            assert_eq!(started(), released + 1, "one phase reads at a time");
                            gate.add_permits(1);
                            released += 1;
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
        })
        .await
        .expect("the stream ends")
    });
    let (ids, released) = ids;
    assert_eq!(
        ids,
        (0..(3 * ROWS_PER_GROUP) as i64)
            .filter(|id| *id != 1)
            .collect::<Vec<_>>()
    );
    // The delete file, the footer's tail and metadata, then one data read
    // per row group.
    assert!(released >= 6, "saw {released} managed reads");
}

#[test]
fn a_page_stream_issues_the_reads_its_page_source_issues() {
    let count_reads = |stream: bool| {
        let mut harness = harness_of(write_large_data_file);
        let spawner = Arc::new(CountingFileIoSpawner {
            handle: harness._runtime.handle().clone(),
            spawned: std::sync::atomic::AtomicUsize::new(0),
        });
        route_through(&mut harness, spawner.clone());
        let schema = iceberg_schema();
        let handle = table_handle(&schema, false);
        let split = whole_file_split(&harness, 3);
        let ids = if stream {
            let (mut host, turn) = connector_test_turn();
            let mut stream = harness
                .page_stream_with(
                    &split,
                    &handle,
                    &id_column(&schema),
                    no_dynamic_filter(),
                    &turn,
                )
                .expect("page stream");
            drain_stream(&harness, &mut stream, &mut host)
        } else {
            let mut source = harness
                .page_source(&split, &handle, &id_column(&schema))
                .expect("page source");
            drain_ids(&mut source)
        };
        (
            ids,
            spawner.spawned.load(std::sync::atomic::Ordering::SeqCst),
        )
    };
    let (source_ids, source_reads) = count_reads(false);
    let (stream_ids, stream_reads) = count_reads(true);
    assert_eq!(stream_ids, source_ids);
    assert!(source_reads > 0);
    assert_eq!(stream_reads, source_reads, "no GET is repeated or added");
}

/// A Puffin deletion vector naming `positions` of the harness's data file.
fn deletion_vector_of(harness: &Harness, positions: &[u64]) -> IcebergDeleteFile {
    let path = std::path::Path::new(&harness.file_name)
        .parent()
        .expect("data directory")
        .join("dv.puffin");
    let mut vector = crate::commit::DeletionVector::new();
    for position in positions {
        vector.insert(*position).expect("position");
    }
    let payload = vector.to_iceberg_payload().expect("payload");
    fs::write(&path, &payload).expect("write deletion vector");
    IcebergDeleteFile::try_new(IcebergDeleteFileParams {
        partition_spec_id: 0,
        partition_data_json: r#"{"version":1,"values":[]}"#.to_owned(),
        content: IcebergDeleteFileContent::PositionDeletes,
        path: path.to_string_lossy().to_string(),
        format: IcebergFileFormat::Puffin,
        record_count: positions.len() as i64,
        file_size_in_bytes: payload.len() as i64,
        added_snapshot_id: None,
        equality_field_ids: Vec::new(),
        row_position_lower_bound: None,
        row_position_upper_bound: None,
        data_sequence_number: 9,
        content_offset: Some(0),
        content_size_in_bytes: Some(payload.len() as i64),
        referenced_data_file: Some(harness.file_name.clone()),
        decryption_data: None,
    })
    .expect("deletion vector descriptor")
}

#[test]
fn a_page_stream_applies_a_deletion_vector_and_keeps_absolute_positions() {
    let harness = harness(3);
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let records = (3 * ROWS_PER_GROUP) as i64;
    let (mut host, turn) = connector_test_turn();
    // Each read as a stream first, so that the stream loads the split's
    // deletes, and then as a page source.
    let mut read_both_ways = |split: &IcebergSplit, columns: &[IcebergColumnHandle]| {
        let mut stream = harness
            .page_stream_with(split, &handle, columns, no_dynamic_filter(), &turn)
            .expect("page stream");
        let streamed = drain_stream(&harness, &mut stream, &mut host);
        let mut source = harness
            .page_source(split, &handle, columns)
            .expect("page source");
        assert_eq!(streamed, drain_ids(&mut source));
        streamed
    };

    let deleted = build_split(
        &harness.file_name,
        SplitOptions {
            deletes: vec![deletion_vector_of(&harness, &[1, 5])],
            ..SplitOptions::whole_file(harness.file_size, records)
        },
    );
    assert_eq!(
        read_both_ways(&deleted, &id_column(&schema)),
        (0..records)
            .filter(|id| *id != 1 && *id != 5)
            .collect::<Vec<_>>()
    );

    // A split that starts at the last row group reads it at its absolute
    // positions, not renumbered from the split's start.
    let start = harness.offsets[2];
    let bounded = build_split(
        &harness.file_name,
        SplitOptions {
            start: start as i64,
            length: (harness.file_size - start) as i64,
            file_size: harness.file_size as i64,
            file_record_count: records,
            first_row_id: Some(1_000),
            ..SplitOptions::whole_file(harness.file_size, records)
        },
    );
    assert_eq!(
        read_both_ways(&bounded, &[row_id_column()]),
        (1_000 + 2 * ROWS_PER_GROUP as i64..1_000 + records).collect::<Vec<_>>()
    );
}

#[test]
fn a_second_stream_over_a_file_reuses_its_footer() {
    let mut harness = harness_of(write_large_data_file);
    let spawner = Arc::new(CountingFileIoSpawner {
        handle: harness._runtime.handle().clone(),
        spawned: std::sync::atomic::AtomicUsize::new(0),
    });
    route_through(&mut harness, spawner.clone());
    let schema = iceberg_schema();
    let handle = table_handle(&schema, false);
    let split = whole_file_split(&harness, 3);
    let (mut host, turn) = connector_test_turn();
    let spawned = || spawner.spawned.load(std::sync::atomic::Ordering::SeqCst);
    let mut reads = Vec::new();
    for _ in 0..2 {
        let before = spawned();
        let mut stream = harness
            .page_stream_with(
                &split,
                &handle,
                &id_column(&schema),
                no_dynamic_filter(),
                &turn,
            )
            .expect("page stream");
        assert_eq!(
            drain_stream(&harness, &mut stream, &mut host).len(),
            3 * ROWS_PER_GROUP
        );
        harness
            ._runtime
            .block_on(stream.close())
            .expect("closing a drained stream");
        reads.push(spawned() - before);
    }
    assert_eq!(harness.footers.len().expect("footer count"), 1);
    assert_eq!(
        reads[1], 3,
        "the second stream reads its three row groups and no footer: {reads:?}"
    );
    assert!(
        reads[0] > reads[1],
        "only the first read the footer: {reads:?}"
    );
}
