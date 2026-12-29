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

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{ListArray, MapArray};
use novarocks_connector_api::connector::read_stack::SchemaTableName;
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorReservationBackend, ConnectorResourceCheckpoint,
    ConnectorResourceClass, ConnectorResourceLedger,
};
use novarocks_fs::{
    FileCancellation, FileIoRuntime, FileIoSpawner, FsAccessResolver, TokioFileIoRuntime,
    TokioFileIoSpawner,
};

use crate::iceberg::spec::{
    DataFileBuilder, DataFileFormat, FormatVersion, ManifestListWriter, ManifestWriterBuilder,
    NestedField, Operation, PartitionSpec, Snapshot, SnapshotReference, SortOrder, Struct, Summary,
    TableMetadataBuilder, Transform,
};
use crate::typed_read::system_table::{IcebergSystemTableReferenceParams, TrinoManifestFileParams};
use crate::typed_read::test_spawners::{GatedFileIoSpawner, route_reads_through};
use crate::typed_read::test_streams::{DrivenStream, begin_test_turn, connector_test_turn};

use super::*;
use crate::typed_read::system_table::SystemRelationSplit;

const SNAPSHOT_ID: i64 = 100;
const SNAPSHOT_SEQUENCE_NUMBER: i64 = 3;

fn runtime_and_binding() -> (tokio::runtime::Runtime, IcebergReadBinding, FileReadContext) {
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
    (runtime, binding, context)
}

fn provider(binding: &IcebergReadBinding, context: &FileReadContext) -> IcebergSystemTableProvider {
    IcebergSystemTableProvider::new(
        binding.clone(),
        context.clone(),
        NonZeroUsize::new(1024).expect("nonzero"),
    )
}

#[test]
fn metadata_pages_follow_the_engine_row_limit_and_keep_order() {
    let (_runtime, _binding, context) = runtime_and_binding();
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]));
    let max_rows = novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY
        .max_rows
        .get() as usize;
    let row_count = max_rows + 1;
    let ids = Arc::new(Int64Array::from_iter_values(0..row_count as i64));
    let mut source = IcebergSystemPageSource::new(
        &schema,
        vec![ids],
        &[0],
        row_count,
        NonZeroUsize::new(max_rows).expect("nonzero engine row limit"),
        0,
        &context,
    )
    .expect("metadata source");
    let first = source.next_page().expect("page").expect("first page");
    assert_eq!(first.position_count(), max_rows);
    let tail = source.next_page().expect("page").expect("last row");
    assert_eq!(tail.position_count(), 1);
    let rows = [first, tail].into_iter().flat_map(|page| {
        let (_, columns) = page.into_columns().expect("materialize page");
        let ids = columns[0].as_any().downcast_ref::<Int64Array>().unwrap();
        ids.values().to_vec()
    });
    assert!(rows.eq(0..row_count as i64));
    assert_eq!(source.metrics().completed_positions, row_count as u64);
    assert!(source.next_page().expect("end of metadata").is_none());
}

// -- pure schema fixtures, no I/O -------------------------------------

fn test_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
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
        .expect("schema")
}

fn identity_spec(schema: &Schema, spec_id: i32, column: &str) -> PartitionSpec {
    named_identity_spec(schema, spec_id, column, column)
}

fn named_identity_spec(
    schema: &Schema,
    spec_id: i32,
    column: &str,
    partition_name: &str,
) -> PartitionSpec {
    PartitionSpec::builder(Arc::new(schema.clone()))
        .with_spec_id(spec_id)
        .add_partition_field(column, partition_name, Transform::Identity)
        .expect("partition field")
        .build()
        .expect("partition spec")
}

fn column_names(schema: &SchemaRef) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[test]
fn files_frozen_schema_round_trip_keeps_canonical_list_child_identity() {
    let schema = with_pure_declaration(|creation| {
        let columns = schema_author::fixed_columns(IcebergSystemTableType::Files, creation)?;
        source_schema(columns, creation)
    })
    .unwrap();
    let authored = metadata_relation_row(&schema).unwrap();
    let json = type_to_json(&authored).unwrap();
    let decoded =
        super::super::column_handle::parse_type(&json, "metadata_table_schema_json").unwrap();
    assert_eq!(decoded, authored);
    let Type::Struct(fields) = &authored else {
        panic!("ROW")
    };
    for name in ["split_offsets", "equality_ids"] {
        let field = fields
            .fields()
            .iter()
            .find(|field| field.name == name)
            .unwrap();
        let Type::List(list) = field.field_type.as_ref() else {
            panic!("LIST")
        };
        assert_eq!(list.element_field.name, "element");
        assert!(!list.element_field.required);
        let DataType::List(item) = schema.field_with_name(name).unwrap().data_type() else {
            panic!("Arrow List")
        };
        assert_eq!(item.name(), "item");
    }
}

#[test]
fn files_freezes_the_twenty_seven_public_columns_in_order() {
    let schema = test_schema();
    let specs = vec![identity_spec(&schema, 7, "region")];
    let relation = system_relation_schema(IcebergSystemTableType::Files, &schema, &specs).unwrap();
    assert_eq!(
        column_names(&relation),
        [
            "content",
            "file_path",
            "file_format",
            "spec_id",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
            "readable_metrics",
            "added_snapshot_id",
            "file_sequence_number",
            "data_sequence_number",
            "referenced_data_file",
            "pos",
            "manifest_location",
            "first_row_id",
            "content_offset",
            "content_size_in_bytes",
        ]
    );
    for (name, ty, nullable) in [
        ("content", DataType::Int32, false),
        ("file_path", DataType::Utf8View, false),
        ("record_count", DataType::Int64, false),
        (
            "column_sizes",
            map_type(DataType::Int32, DataType::Int64),
            true,
        ),
        ("key_metadata", DataType::BinaryView, true),
        ("split_offsets", list_type(DataType::Int64), true),
        ("equality_ids", list_type(DataType::Int32), true),
        ("sort_order_id", DataType::Int32, true),
        ("readable_metrics", DataType::LargeBinary, true),
        ("added_snapshot_id", DataType::Int64, true),
        ("file_sequence_number", DataType::Int64, true),
        ("data_sequence_number", DataType::Int64, true),
        ("referenced_data_file", DataType::Utf8View, true),
        ("pos", DataType::Int64, true),
        ("manifest_location", DataType::Utf8View, false),
        ("first_row_id", DataType::Int64, true),
        ("content_offset", DataType::Int64, true),
        ("content_size_in_bytes", DataType::Int64, true),
    ] {
        let field = relation.field_with_name(name).unwrap();
        assert_eq!(field.data_type(), &ty, "{name}");
        assert_eq!(field.is_nullable(), nullable, "{name}");
    }
    let unpartitioned =
        system_relation_schema(IcebergSystemTableType::Files, &schema, &[]).unwrap();
    assert_eq!(unpartitioned.fields().len(), 26);
    assert!(unpartitioned.field_with_name("partition").is_err());
}

#[test]
fn files_bounds_are_nullable_typed_rows_keyed_by_field_id() {
    let schema = test_schema();
    let relation = system_relation_schema(IcebergSystemTableType::Files, &schema, &[]).unwrap();
    for name in ["lower_bounds", "upper_bounds"] {
        let field = relation.field_with_name(name).unwrap();
        let DataType::Struct(fields) = field.data_type() else {
            panic!("{name} must be a ROW");
        };
        assert_eq!(fields[0].name(), "1");
        assert_eq!(fields[0].data_type(), &DataType::Int64);
        assert_eq!(fields[1].name(), "2");
        assert_eq!(fields[1].data_type(), &DataType::Utf8View);
        assert!(fields.iter().all(|member| member.is_nullable()));
        assert!(field.is_nullable());
    }
}

#[test]
fn entries_freezes_the_nested_data_file_and_readable_metrics_shape() {
    let schema = test_schema();
    let specs = vec![identity_spec(&schema, 7, "region")];
    let relation =
        system_relation_schema(IcebergSystemTableType::Entries, &schema, &specs).unwrap();
    assert_eq!(
        column_names(&relation),
        [
            "status",
            "snapshot_id",
            "sequence_number",
            "file_sequence_number",
            "data_file",
            "readable_metrics",
        ]
    );
    assert_eq!(relation.fields()[0].data_type(), &DataType::Int32);
    assert!(!relation.fields()[0].is_nullable());
    for field in &relation.fields()[1..4] {
        assert_eq!(field.data_type(), &DataType::Int64);
        assert!(field.is_nullable());
    }
    let data_file = relation.field_with_name("data_file").unwrap();
    assert!(!data_file.is_nullable());
    let DataType::Struct(fields) = data_file.data_type() else {
        panic!("data_file must be a ROW");
    };
    assert_eq!(
        fields
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        [
            "content",
            "file_path",
            "file_format",
            "spec_id",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
        ]
    );
    for name in ["lower_bounds", "upper_bounds"] {
        let field = fields.iter().find(|field| field.name() == name).unwrap();
        assert_eq!(
            field.data_type(),
            &map_type(DataType::Int32, DataType::Utf8View)
        );
        assert!(field.is_nullable());
    }
    assert_eq!(
        relation
            .field_with_name("readable_metrics")
            .unwrap()
            .data_type(),
        &DataType::LargeBinary
    );
    let unpartitioned =
        system_relation_schema(IcebergSystemTableType::Entries, &schema, &[]).unwrap();
    let DataType::Struct(fields) = unpartitioned
        .field_with_name("data_file")
        .unwrap()
        .data_type()
    else {
        panic!("data_file must be a ROW");
    };
    assert!(fields.iter().all(|field| field.name() != "partition"));
}

#[test]
fn snapshots_history_refs_and_manifests_freeze_their_exact_shapes() {
    let schema = test_schema();
    let specs = vec![identity_spec(&schema, 7, "region")];

    let snapshots =
        system_relation_schema(IcebergSystemTableType::Snapshots, &schema, &specs).expect("schema");
    assert_eq!(
        column_names(&snapshots),
        vec![
            "committed_at",
            "snapshot_id",
            "parent_id",
            "operation",
            "manifest_list",
            "summary",
        ]
    );
    assert_eq!(
        snapshots
            .field_with_name("committed_at")
            .expect("committed_at")
            .data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some(UTC_TIME_ZONE.into()))
    );
    assert_eq!(
        snapshots
            .field_with_name("summary")
            .expect("summary")
            .data_type(),
        &map_type(DataType::Utf8View, DataType::Utf8View)
    );

    let history =
        system_relation_schema(IcebergSystemTableType::History, &schema, &specs).expect("schema");
    assert_eq!(
        column_names(&history),
        vec![
            "made_current_at",
            "snapshot_id",
            "parent_id",
            "is_current_ancestor",
        ]
    );
    assert_eq!(
        history
            .field_with_name("made_current_at")
            .expect("made_current_at")
            .data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some(UTC_TIME_ZONE.into()))
    );
    assert_eq!(
        history
            .field_with_name("is_current_ancestor")
            .expect("is_current_ancestor")
            .data_type(),
        &DataType::Boolean
    );

    let refs =
        system_relation_schema(IcebergSystemTableType::Refs, &schema, &specs).expect("schema");
    assert_eq!(
        refs.fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect::<Vec<_>>(),
        vec![
            ("name".to_string(), DataType::Utf8View),
            ("type".to_string(), DataType::Utf8View),
            ("snapshot_id".to_string(), DataType::Int64),
            ("max_reference_age_in_ms".to_string(), DataType::Int64),
            ("min_snapshots_to_keep".to_string(), DataType::Int32),
            ("max_snapshot_age_in_ms".to_string(), DataType::Int64),
        ]
    );

    let manifests =
        system_relation_schema(IcebergSystemTableType::Manifests, &schema, &specs).expect("schema");
    assert_eq!(
        manifests
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect::<Vec<_>>(),
        vec![
            ("content".to_string(), DataType::Int32),
            ("path".to_string(), DataType::Utf8View),
            ("length".to_string(), DataType::Int64),
            ("partition_spec_id".to_string(), DataType::Int32),
            ("added_snapshot_id".to_string(), DataType::Int64),
            ("added_data_files_count".to_string(), DataType::Int32),
            ("added_rows_count".to_string(), DataType::Int64),
            ("existing_data_files_count".to_string(), DataType::Int32),
            ("existing_rows_count".to_string(), DataType::Int64),
            ("deleted_data_files_count".to_string(), DataType::Int32),
            ("deleted_rows_count".to_string(), DataType::Int64),
            ("partition_summaries".to_string(), partition_summary_type()),
        ]
    );
    assert!(
        manifests.fields()[5..11]
            .iter()
            .all(|field| field.is_nullable())
    );
}

#[test]
fn partition_value_slots_preserve_same_name_case_and_generated_name_collisions() {
    let schema = test_schema();
    let specs = [(0,1000,"p"),(1,1001,"P"),(2,1002,"p_1000"),(3,1003,"p_1000_1")]
        .into_iter().map(|(spec_id,field_id,name)| serde_json::from_value::<PartitionSpec>(serde_json::json!({
            "spec-id":spec_id,"fields":[{"field-id":field_id,"source-id":2,"name":name,"transform":"identity"}]
        })).unwrap()).collect::<Vec<_>>();
    let unified = crate::partition_row::UnifiedPartitionRow::of(&schema, &specs).unwrap();
    let mut rows = Vec::new();
    for (slot, spec) in specs.iter().enumerate() {
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!("data/{slot}.parquet"))
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::string(format!(
                "value-{slot}"
            )))]))
            .partition_spec_id(spec.spec_id())
            .record_count(1)
            .file_size_in_bytes(100)
            .build()
            .unwrap();
        let manifest = Manifest::new(
            crate::iceberg::spec::ManifestMetadata {
                schema: Arc::new(schema.clone()),
                schema_id: schema.schema_id(),
                partition_spec: spec.clone(),
                format_version: FormatVersion::V2,
                content: crate::iceberg::spec::ManifestContentType::Data,
            },
            vec![crate::iceberg::spec::ManifestEntry {
                status: ManifestStatus::Added,
                snapshot_id: Some(SNAPSHOT_ID),
                sequence_number: Some(1),
                file_sequence_number: Some(1),
                data_file: file,
            }],
        );
        let descriptor = TrinoManifestFile::try_new(TrinoManifestFileParams {
            path: format!("metadata/{slot}.avro"),
            length: 100,
            partition_spec_id: spec.spec_id(),
            content: crate::typed_read::TrinoManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: SNAPSHOT_ID,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            first_row_id: None,
            key_metadata: Vec::new(),
        })
        .unwrap();
        let entry = &manifest.entries()[0];
        assert_eq!(descriptor.partition_spec_id(), spec.spec_id());
        rows.push(partition_values(entry.data_file(), spec, &unified).unwrap());
    }
    for kind in [
        IcebergSystemTableType::Files,
        IcebergSystemTableType::Entries,
    ] {
        let output_schema = system_relation_schema(kind, &schema, &specs).unwrap();
        let partition_type = match kind {
            IcebergSystemTableType::Files => output_schema
                .field_with_name("partition")
                .unwrap()
                .data_type(),
            IcebergSystemTableType::Entries => {
                let DataType::Struct(fields) = output_schema
                    .field_with_name("data_file")
                    .unwrap()
                    .data_type()
                else {
                    panic!("data_file ROW");
                };
                fields
                    .iter()
                    .find(|field| field.name() == "partition")
                    .unwrap()
                    .data_type()
            }
            _ => unreachable!(),
        };
        let partitions =
            partition_struct_array(partition_type, &rows.iter().collect::<Vec<_>>()).unwrap();
        let partition = partitions.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(
            partition.column_names(),
            vec!["p_1000_2", "P", "p_1000", "p_1000_1"]
        );
        for slot in 0..4 {
            let column = partition
                .column(slot)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let expected = (0..4)
                .map(|row| (row == slot).then(|| format!("value-{slot}")))
                .collect::<Vec<_>>();
            assert_eq!(
                column
                    .iter()
                    .map(|value| value.map(str::to_owned))
                    .collect::<Vec<_>>(),
                expected,
                "{kind:?} slot {slot}"
            );
        }
    }
}

#[test]
fn partition_field_ids_keep_renamed_values_in_one_canonical_slot() {
    let schema = test_schema();
    let spec = |id, name: &str| {
        serde_json::from_value::<PartitionSpec>(serde_json::json!({
        "spec-id": id, "fields": [{"field-id":1000,"source-id":2,"name":name,"transform":"identity"}]
    })).unwrap()
    };
    let old = spec(0, "old_region");
    let new = spec(1, "region");
    let unified =
        crate::partition_row::UnifiedPartitionRow::of(&schema, &[new.clone(), old.clone()])
            .unwrap();
    assert_eq!(unified.field_ids(), vec![1000]);
    let row_type = unified.arrow_type().unwrap();
    assert_eq!(
        row_type,
        DataType::Struct(vec![Arc::new(Field::new("region", DataType::Utf8View, true))].into())
    );
    let data = |id| {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!("data/{id}.parquet"))
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::string("east"))]))
            .partition_spec_id(id)
            .record_count(1)
            .file_size_in_bytes(100)
            .build()
            .unwrap()
    };
    let old_values = partition_values(&data(0), &old, &unified).unwrap();
    let new_values = partition_values(&data(1), &new, &unified).unwrap();
    let rows = partition_struct_array(&row_type, &[&old_values, &new_values]).unwrap();
    let rows = rows.as_any().downcast_ref::<StructArray>().unwrap();
    let values = rows
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        vec![Some("east"), Some("east")]
    );
}

// -- real metadata on disk --------------------------------------------

/// A real Iceberg table on disk: manifests, a manifest list, and the exact
/// metadata file a frozen reference points at. The caller owns the tempdir.
struct Warehouse {
    metadata_location: String,
    metadata: TableMetadata,
}

fn data_file(path: &str, region: &str, records: u64, size: u64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::from_iter([Some(Literal::Primitive(
            PrimitiveLiteral::String(region.to_string()),
        ))]))
        .partition_spec_id(0)
        .record_count(records)
        .file_size_in_bytes(size)
        .lower_bounds(HashMap::from([(1, Datum::long(1_i64))]))
        .upper_bounds(HashMap::from([(1, Datum::long(9_i64))]))
        .null_value_counts(HashMap::from([(1_i32, 0_u64)]))
        .column_sizes(HashMap::from([(1_i32, 64_u64)]))
        .build()
        .expect("data file")
}

/// One snapshot with two manifests: the first holds two live data files and
/// the second holds one file that has already been deleted, so `$files` and
/// `$entries` must disagree about it.
async fn build_warehouse(dir: &Path, binding: IcebergReadBinding) -> Warehouse {
    build_warehouse_with_manifests(dir, binding, FormatVersion::V2, false, None).await
}

async fn build_warehouse_with_manifests(
    dir: &Path,
    binding: IcebergReadBinding,
    version: FormatVersion,
    with_deletes: bool,
    existing: Option<DataFile>,
) -> Warehouse {
    let location = format!("file://{}", dir.display());
    std::fs::create_dir_all(dir.join("metadata")).expect("metadata dir");
    let schema = test_schema();
    // `TableMetadataBuilder::new` reassigns the initial spec to id 0, so the
    // manifests must declare the same id or they would name a spec the
    // metadata does not have.
    let spec = identity_spec(&schema, 0, "region");
    let file_io = crate::fs_io::build_file_io_for_location(&location, binding);

    let data_writer = |path: &str| {
        let builder = ManifestWriterBuilder::new(
            file_io.new_output(path).expect("manifest output"),
            Some(SNAPSHOT_ID),
            Arc::new(schema.clone()),
            spec.clone(),
        );
        match version {
            FormatVersion::V2 => builder.build_v2_data(),
            FormatVersion::V3 => builder.build_v3_data(),
            FormatVersion::V1 => unreachable!("the fixture uses v2 or v3 manifests"),
        }
    };
    let mut manifests = Vec::new();
    let live_path = format!("{location}/metadata/live.avro");
    let mut writer = data_writer(&live_path);
    writer
        .add_file(data_file("data/a.parquet", "east", 10, 1_024), 1)
        .expect("add file");
    writer
        .add_file(data_file("data/b.parquet", "west", 20, 2_048), 1)
        .expect("add file");
    if let Some(file) = existing {
        writer
            .add_existing_file(file, SNAPSHOT_ID - 1, 1, Some(1))
            .expect("carry the existing file");
    }
    if with_deletes {
        writer
            .add_file(data_file("data/d.parquet", "east", 15, 1_536), 1)
            .unwrap();
    }
    let mut manifest = writer.write_manifest_file().await.expect("write manifest");
    manifest.sequence_number = 1;
    manifest.min_sequence_number = 1;
    manifests.push(manifest);

    let removed_path = format!("{location}/metadata/removed.avro");
    let mut writer = data_writer(&removed_path);
    writer
        .add_delete_file(data_file("data/c.parquet", "east", 5, 512), 1, Some(1))
        .expect("delete file");
    let mut manifest = writer.write_manifest_file().await.expect("write manifest");
    manifest.sequence_number = 1;
    manifest.min_sequence_number = 1;
    manifests.push(manifest);

    if with_deletes {
        let path = format!("{location}/metadata/deletes.avro");
        let mut writer = ManifestWriterBuilder::new(
            file_io.new_output(&path).unwrap(),
            Some(SNAPSHOT_ID),
            Arc::new(schema.clone()),
            spec.clone(),
        )
        .build_v2_deletes();
        let delete = |path: &str, content: DataContentType, region: &str, target: Option<&str>| {
            let mut builder = DataFileBuilder::default();
            builder
                .content(content)
                .file_path(path.to_owned())
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::from_iter([Some(Literal::string(region))]))
                .partition_spec_id(0)
                .record_count(1)
                .file_size_in_bytes(128);
            if content == DataContentType::EqualityDeletes {
                builder.equality_ids(Some(vec![1]));
            }
            if let Some(target) = target {
                builder.referenced_data_file(Some(target.to_owned()));
            }
            builder.build().unwrap()
        };
        writer
            .add_file(
                delete(
                    "delete/p.parquet",
                    DataContentType::PositionDeletes,
                    "east",
                    Some("data/a.parquet"),
                ),
                1,
            )
            .unwrap();
        writer
            .add_file(
                delete(
                    "delete/e.parquet",
                    DataContentType::EqualityDeletes,
                    "east",
                    None,
                ),
                2,
            )
            .unwrap();
        // Same-sequence equality does not apply; exact-target position
        // metadata for a different data path does not apply either.
        writer
            .add_file(
                delete(
                    "delete/old.parquet",
                    DataContentType::EqualityDeletes,
                    "west",
                    None,
                ),
                1,
            )
            .unwrap();
        writer
            .add_file(
                delete(
                    "delete/foreign.parquet",
                    DataContentType::PositionDeletes,
                    "east",
                    Some("data/missing.parquet"),
                ),
                2,
            )
            .unwrap();
        let mut manifest = writer.write_manifest_file().await.unwrap();
        manifest.sequence_number = SNAPSHOT_SEQUENCE_NUMBER;
        manifest.min_sequence_number = 1;
        manifests.push(manifest);
    }

    let manifest_list_path = format!("{location}/metadata/snap-{SNAPSHOT_ID}.avro");
    let output = file_io
        .new_output(&manifest_list_path)
        .expect("manifest list output")
        .writer()
        .await
        .expect("manifest list writer");
    let row_range = (version == FormatVersion::V3).then(|| {
        manifests
            .iter()
            .filter(|manifest| manifest.content == crate::iceberg::spec::ManifestContentType::Data)
            .map(|manifest| {
                manifest.added_rows_count.unwrap() + manifest.existing_rows_count.unwrap()
            })
            .sum()
    });
    let mut list_writer = match row_range {
        Some(_) => {
            ManifestListWriter::v3(output, SNAPSHOT_ID, None, SNAPSHOT_SEQUENCE_NUMBER, Some(0))
        }
        None => ManifestListWriter::v2(output, SNAPSHOT_ID, None, SNAPSHOT_SEQUENCE_NUMBER),
    };
    list_writer
        .add_manifests(manifests.into_iter())
        .expect("add manifests");
    list_writer.close().await.expect("close manifest list");

    let snapshot = Snapshot::builder()
        .with_snapshot_id(SNAPSHOT_ID)
        .with_sequence_number(SNAPSHOT_SEQUENCE_NUMBER)
        .with_timestamp_ms(1_700_000_000_000)
        .with_manifest_list(manifest_list_path)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::from([(
                "added-data-files".to_string(),
                if with_deletes { "3" } else { "2" }.to_string(),
            )]),
        })
        .with_schema_id(0);
    let snapshot = match row_range {
        Some(rows) => snapshot.with_row_range(0, rows).build(),
        None => snapshot.build(),
    };
    let metadata = TableMetadataBuilder::new(
        schema,
        spec.into_unbound(),
        SortOrder::unsorted_order(),
        location.clone(),
        version,
        HashMap::new(),
    )
    .expect("metadata builder")
    .add_snapshot(snapshot)
    .expect("add snapshot")
    .set_ref(
        "main",
        SnapshotReference::new(
            SNAPSHOT_ID,
            SnapshotRetention::Branch {
                min_snapshots_to_keep: Some(2),
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        ),
    )
    .expect("set main")
    .set_ref(
        crate::commit::mv_publication_fence::MV_PUBLICATION_FENCE_REF,
        SnapshotReference::new(
            SNAPSHOT_ID,
            SnapshotRetention::Tag {
                max_ref_age_ms: None,
            },
        ),
    )
    .expect("set fence ref")
    .build()
    .expect("metadata")
    .metadata;

    write_warehouse_metadata(dir, metadata)
}

fn write_warehouse_metadata(dir: &Path, metadata: TableMetadata) -> Warehouse {
    std::fs::create_dir_all(dir.join("metadata")).expect("metadata dir");
    let metadata_location = format!(
        "file://{}/metadata/00001-frozen.metadata.json",
        dir.display()
    );
    std::fs::write(
        dir.join("metadata/00001-frozen.metadata.json"),
        serde_json::to_vec(&metadata).expect("metadata json"),
    )
    .expect("write metadata");

    Warehouse {
        metadata_location,
        metadata,
    }
}

fn reference(
    warehouse: &Warehouse,
    relation: IcebergSystemTableType,
    snapshot_id: Option<i64>,
) -> IcebergSystemTableReference {
    IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
        schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
        system_table_type: relation,
        metadata_file_location: warehouse.metadata_location.clone(),
        table_uuid: warehouse.metadata.uuid().hyphenated().to_string(),
        snapshot_id,
    })
    .expect("reference")
}

fn refusal(result: Result<Vec<Vec<ArrayRef>>, ConnectorError>) -> ConnectorError {
    result.expect_err("the reader was expected to fail closed")
}

/// Reads a stream to its end and closes it.
fn drain_driven(mut source: DrivenStream<'_>) -> Result<Vec<Vec<ArrayRef>>, ConnectorError> {
    let mut pages = Vec::new();
    while let Some(page) = source.next_page()? {
        let (_, columns) = page.into_columns().expect("columns");
        pages.push(columns);
    }
    assert!(source.is_finished());
    source.close()?;
    Ok(pages)
}

/// Read singleton work units, or each independent entries manifest unit.
fn single_backend_pages(
    runtime: &tokio::runtime::Runtime,
    provider: &IcebergSystemTableProvider,
    reference: &IcebergSystemTableReference,
    columns: &[IcebergColumnHandle],
) -> Result<Vec<Vec<ArrayRef>>, ConnectorError> {
    if reference.system_table_type() == IcebergSystemTableType::Entries {
        let mut pages = Vec::new();
        for split in manifest_splits(runtime, provider, reference)? {
            let (host, turn) = connector_test_turn();
            let stream = provider.create_page_stream(
                &split.scan,
                &super::super::IcebergReadSplit::SystemManifest(split.split.clone()),
                &canonical_columns(&split.scan, columns),
                &turn,
            )?;
            pages.extend(drain_driven(DrivenStream::new(runtime, stream, host))?);
        }
        // Preserve the pre-existing relation-wide value assertions after
        // independently reading every manifest through the unit channel.
        if pages.len() > 1 {
            let columns = (0..pages[0].len())
                .map(|ordinal| {
                    let arrays = pages
                        .iter()
                        .map(|page| page[ordinal].as_ref())
                        .collect::<Vec<_>>();
                    arrow::compute::concat(&arrays).map_err(|error| invalid(error.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(vec![columns]);
        }
        return Ok(pages);
    }
    let split = super::super::IcebergReadSplit::SystemRelation(SystemRelationSplit::try_new(
        reference.clone(),
    )?);
    let scan = SystemTableScan::empty_for_test(reference.clone());
    let (host, turn) = connector_test_turn();
    let stream =
        provider.create_page_stream(&scan, &split, &canonical_columns(&scan, columns), &turn)?;
    drain_driven(DrivenStream::new(runtime, stream, host))
}

struct TestManifestSplit {
    scan: SystemTableScan,
    split: SystemManifestSplit,
}

impl std::ops::Deref for TestManifestSplit {
    type Target = SystemManifestSplit;

    fn deref(&self) -> &SystemManifestSplit {
        &self.split
    }
}

fn canonical_columns(
    scan: &SystemTableScan,
    columns: &[IcebergColumnHandle],
) -> Vec<IcebergColumnHandle> {
    columns
        .iter()
        .map(|column| {
            scan.columns()
                .iter()
                .find(|known| {
                    known.base_column_identity().name() == column.base_column_identity().name()
                })
                .expect("test projection belongs to the frozen scan")
                .clone()
        })
        .collect()
}

fn manifest_splits(
    runtime: &tokio::runtime::Runtime,
    provider: &IcebergSystemTableProvider,
    reference: &IcebergSystemTableReference,
) -> Result<Vec<TestManifestSplit>, ConnectorError> {
    if reference.snapshot_id().is_none() {
        return Ok(Vec::new());
    }
    let mut reader = FrozenMetadataReader::new(&provider.binding, &provider.context);
    let metadata = runtime.block_on(reader.load_metadata(reference))?;
    let manifests = runtime
        .block_on(read_snapshot_manifests(&mut reader, reference, &metadata))?
        .files;
    let scan = SystemTableScan::from_metadata(reference.clone(), &metadata)?;
    manifests
        .into_iter()
        .map(|manifest| {
            let split = SystemManifestSplit::try_new(reference.clone(), manifest)?;
            Ok(TestManifestSplit {
                scan: scan.clone(),
                split,
            })
        })
        .collect()
}

/// A `$files` split read to its end through its page stream.
fn files_pages(
    runtime: &tokio::runtime::Runtime,
    provider: &IcebergSystemTableProvider,
    split: &TestManifestSplit,
    columns: &[IcebergColumnHandle],
) -> Result<Vec<Vec<ArrayRef>>, ConnectorError> {
    let (host, turn) = connector_test_turn();
    let stream = provider.create_page_stream(
        &split.scan,
        &super::super::IcebergReadSplit::SystemManifest(split.split.clone()),
        &canonical_columns(&split.scan, columns),
        &turn,
    )?;
    drain_driven(DrivenStream::new(runtime, stream, host))
}

fn all_columns(schema: &SchemaRef) -> Vec<IcebergColumnHandle> {
    // Column handles carry an Iceberg field ID and an Iceberg type; a
    // system relation's columns are named metadata columns, so the identity
    // name is the part that selects them and the type is only along for the
    // ride.
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            let nested = NestedField::optional(
                i32::try_from(ordinal + 1).expect("ordinal"),
                field.name(),
                Type::Primitive(PrimitiveType::Long),
            );
            IcebergColumnHandle::base_column(&nested).expect("column handle")
        })
        .collect()
}

fn string_column(columns: &[ArrayRef], index: usize) -> Vec<Option<String>> {
    let array = columns[index]
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("string column");
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| array.value(row).to_string()))
        .collect()
}

fn long_column(columns: &[ArrayRef], index: usize) -> Vec<Option<i64>> {
    let array = columns[index]
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("long column");
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
        .collect()
}

fn int_column(columns: &[ArrayRef], index: usize) -> Vec<Option<i32>> {
    let array = columns[index]
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("int column");
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
        .collect()
}

#[test]
fn refs_excludes_connector_private_refs() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);
    let reference = reference(&warehouse, IcebergSystemTableType::Refs, None);
    let schema = system_relation_schema(
        IcebergSystemTableType::Refs,
        warehouse.metadata.current_schema(),
        &[],
    )
    .expect("schema");

    let pages = single_backend_pages(&runtime, &provider, &reference, &all_columns(&schema))
        .expect("pages");
    assert_eq!(pages.len(), 1);
    // `main` survives; the MV publication fence is provider bookkeeping and
    // must not appear as a table ref.
    assert_eq!(string_column(&pages[0], 0), vec![Some("main".to_string())]);
    assert_eq!(
        string_column(&pages[0], 1),
        vec![Some("BRANCH".to_string())]
    );
    assert_eq!(long_column(&pages[0], 2), vec![Some(SNAPSHOT_ID)]);
    assert_eq!(int_column(&pages[0], 4), vec![Some(2)]);
}

#[test]
fn snapshots_reports_a_zoned_commit_time_and_a_summary_map() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);
    let reference = reference(&warehouse, IcebergSystemTableType::Snapshots, None);
    let schema = system_relation_schema(
        IcebergSystemTableType::Snapshots,
        warehouse.metadata.current_schema(),
        &[],
    )
    .expect("schema");

    let pages = single_backend_pages(&runtime, &provider, &reference, &all_columns(&schema))
        .expect("pages");
    let columns = &pages[0];

    let declaration = crate::temporal::declaration(&PrimitiveType::Timestamptz).unwrap();
    let committed_at = novarocks_value_arrays::decode::PreparedTemporalArray::bind(
        declaration,
        columns[0].as_ref(),
        false,
    )
    .expect("zoned timestamp");
    assert_eq!(
        committed_at.value(0).unwrap(),
        Some(crate::temporal::from_storage(declaration, 1_700_000_000_000 * 1_000).unwrap())
    );
    assert_eq!(long_column(columns, 1), vec![Some(SNAPSHOT_ID)]);
    assert_eq!(long_column(columns, 2), vec![None]);
    assert_eq!(string_column(columns, 3), vec![Some("append".to_string())]);

    let summary = columns[5]
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("summary map");
    let entries = summary.value(0);
    let keys = entries
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("keys");
    assert_eq!(keys.value(0), "added-data-files");
}

#[derive(Default)]
struct SnapshotPageCharges {
    retained: AtomicU64,
    reservations: AtomicU64,
}

struct SnapshotPageLedger(Arc<SnapshotPageCharges>);

impl ConnectorResourceLedger for SnapshotPageLedger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(0))
    }

    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        assert!(matches!(
            class,
            ConnectorResourceClass::ReaderOutput | ConnectorResourceClass::ReaderState
        ));
        self.0.reservations.fetch_add(1, Ordering::Relaxed);
        self.0.retained.fetch_add(bytes, Ordering::Relaxed);
        Ok(Box::new(SnapshotPageReservation {
            charges: self.0.clone(),
            bytes,
        }))
    }
}

struct SnapshotPageReservation {
    charges: Arc<SnapshotPageCharges>,
    bytes: u64,
}

impl ConnectorReservationBackend for SnapshotPageReservation {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        self.charges
            .retained
            .fetch_add(additional, Ordering::Relaxed);
        self.bytes += additional;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        self.charges
            .retained
            .fetch_sub(self.bytes - bytes, Ordering::Relaxed);
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for SnapshotPageReservation {
    fn drop(&mut self) {
        self.charges
            .retained
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[test]
fn one_snapshot_page_transfers_actual_arrow_bytes_and_refunds_on_release() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let reference = reference(
        &warehouse,
        IcebergSystemTableType::Snapshots,
        Some(SNAPSHOT_ID),
    );
    let scan = SystemTableScan::from_metadata(reference.clone(), &warehouse.metadata).unwrap();
    let split = super::super::IcebergReadSplit::SystemRelation(
        SystemRelationSplit::try_new(reference).unwrap(),
    );
    let declaration = crate::temporal::declaration(&PrimitiveType::Timestamptz).unwrap();

    // The count plan's first column alone is the minimal failing case.
    // The wider projection also contains a nullable parent and a short string.
    for projection in [&[0][..], &[0, 2, 3][..], &[][..]] {
        let charges = Arc::new(SnapshotPageCharges::default());
        let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(
            SnapshotPageLedger(charges.clone()),
        ));
        let provider = provider(&binding, &context).with_execution_resources(Some(resources));
        let requested = projection
            .iter()
            .map(|&ordinal| scan.columns()[ordinal].clone())
            .collect::<Vec<_>>();
        let (host, turn) = connector_test_turn();
        let stream = provider
            .create_page_stream(&scan, &split, &requested, &turn)
            .unwrap();
        let mut driven = DrivenStream::new(&runtime, stream, host);

        let page = driven.next_page().unwrap().expect("single snapshot page");
        let (rows, columns, custody) = page.into_output_parts();
        assert_eq!(rows, 1);
        assert_eq!(columns.len(), projection.len());
        assert!(custody.source_holds.is_empty());
        let expected_bytes: u64 = columns
            .iter()
            .map(|column| column.get_array_memory_size() as u64)
            .sum();
        assert_eq!(charges.retained.load(Ordering::Relaxed), expected_bytes);
        if projection.is_empty() {
            assert!(custody.new_output.is_none());
            assert_eq!(charges.reservations.load(Ordering::Relaxed), 0);
        } else {
            assert_eq!(custody.new_output.as_ref().unwrap().bytes(), expected_bytes);
            let committed_at = novarocks_value_arrays::decode::PreparedTemporalArray::bind(
                declaration,
                columns[0].as_ref(),
                false,
            )
            .unwrap();
            assert_eq!(
                committed_at.value(0).unwrap(),
                Some(
                    crate::temporal::from_storage(declaration, 1_700_000_000_000 * 1_000).unwrap()
                ),
            );
            if projection.len() == 3 {
                assert_eq!(long_column(&columns, 1), vec![None]);
                assert_eq!(string_column(&columns, 2), vec![Some("append".to_string())]);
            }
        }

        assert!(driven.next_page().unwrap().is_none());
        driven.close().unwrap();
        assert_eq!(charges.retained.load(Ordering::Relaxed), expected_bytes);
        drop(columns);
        drop(custody);
        assert_eq!(charges.retained.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn history_marks_the_current_ancestor() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);
    let reference = reference(&warehouse, IcebergSystemTableType::History, None);
    let schema = system_relation_schema(
        IcebergSystemTableType::History,
        warehouse.metadata.current_schema(),
        &[],
    )
    .expect("schema");

    let pages = single_backend_pages(&runtime, &provider, &reference, &all_columns(&schema))
        .expect("pages");
    let columns = &pages[0];
    assert_eq!(long_column(columns, 1), vec![Some(SNAPSHOT_ID)]);
    let ancestor = columns[3]
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("boolean");
    assert!(ancestor.value(0));
}

#[test]
fn manifests_reads_only_metadata_and_v2_or_v3_list_with_all_six_counts() {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let (runtime, binding, mut context) = runtime_and_binding();
        let dir = tempfile::tempdir().expect("tempdir");
        let existing = data_file("data/existing.parquet", "east", 11, 512);
        let warehouse = runtime.block_on(build_warehouse_with_manifests(
            dir.path(),
            binding.clone(),
            version,
            false,
            Some(existing),
        ));
        for name in ["live.avro", "removed.avro"] {
            std::fs::remove_file(dir.path().join("metadata").join(name)).unwrap();
        }
        let reference = reference(
            &warehouse,
            IcebergSystemTableType::Manifests,
            Some(SNAPSHOT_ID),
        );
        let split = super::super::IcebergReadSplit::SystemRelation(
            SystemRelationSplit::try_new(reference.clone()).unwrap(),
        );
        let scan = SystemTableScan::from_metadata(reference, &warehouse.metadata).unwrap();
        assert_eq!(scan.format_version(), version);
        let schema = scan.source_schema();

        let spawner = GatedFileIoSpawner::closed(runtime.handle().clone());
        let service = route_reads_through(&mut context, spawner.clone());
        let provider = provider(&binding, &context);
        let (host, turn) = connector_test_turn();
        let stream = provider
            .create_page_stream(&scan, &split, scan.columns(), &turn)
            .unwrap();
        assert_eq!(spawner.started(), 0);
        spawner.release(64);
        let pages = drain_driven(DrivenStream::new(&runtime, stream, host)).unwrap();
        assert_eq!(
            spawner.started(),
            4,
            "{version:?}: only a stat and range read for metadata and list"
        );
        runtime.block_on(service.drain()).unwrap();

        assert_eq!(pages.len(), 1);
        let columns = &pages[0];
        assert_eq!(columns[0].len(), 2);
        let integers = |name| int_column(columns, schema.index_of(name).unwrap());
        let longs = |name| long_column(columns, schema.index_of(name).unwrap());
        assert_eq!(integers("content"), [Some(0), Some(0)]);
        assert_eq!(integers("partition_spec_id"), [Some(0), Some(0)]);
        assert_eq!(integers("added_data_files_count"), [Some(2), Some(0)]);
        assert_eq!(longs("added_rows_count"), [Some(30), Some(0)]);
        assert_eq!(integers("existing_data_files_count"), [Some(1), Some(0)]);
        assert_eq!(longs("existing_rows_count"), [Some(11), Some(0)]);
        assert_eq!(integers("deleted_data_files_count"), [Some(0), Some(1)]);
        assert_eq!(longs("deleted_rows_count"), [Some(0), Some(5)]);

        let summaries = columns[schema.index_of("partition_summaries").unwrap()]
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("partition summaries list");
        let first = summaries.value(0);
        let first = first
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("summary struct");
        assert_eq!(first.num_columns(), 4);
        let lower = first
            .column_by_name("lower_bound")
            .unwrap()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("lower bound");
        assert_eq!(lower.value(0), "east");
    }
}

#[test]
fn manifests_with_no_snapshot_reads_metadata_only_and_v1_refuses_before_io() {
    for version in [FormatVersion::V2, FormatVersion::V1] {
        let (runtime, binding, mut context) = runtime_and_binding();
        let dir = tempfile::tempdir().unwrap();
        let metadata = TableMetadataBuilder::new(
            test_schema(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            format!("file://{}", dir.path().display()),
            version,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let warehouse = write_warehouse_metadata(dir.path(), metadata);
        let reference = reference(&warehouse, IcebergSystemTableType::Manifests, None);
        let split = super::super::IcebergReadSplit::SystemRelation(
            SystemRelationSplit::try_new(reference.clone()).unwrap(),
        );
        let scan = SystemTableScan::from_metadata(reference, &warehouse.metadata).unwrap();
        let spawner = GatedFileIoSpawner::closed(runtime.handle().clone());
        let service = route_reads_through(&mut context, spawner.clone());
        let provider = provider(&binding, &context);
        let (host, turn) = connector_test_turn();
        let result = provider.create_page_stream(&scan, &split, scan.columns(), &turn);
        assert_eq!(spawner.started(), 0);
        if version == FormatVersion::V1 {
            let error = result.err().expect("BE refuses a frozen v1 Manifests scan");
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
            assert!(error.message().contains("format version 2 or 3"));
        } else {
            spawner.release(64);
            let stream = result.unwrap();
            assert!(
                drain_driven(DrivenStream::new(&runtime, stream, host))
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                spawner.started(),
                2,
                "stat and range read for metadata only"
            );
        }
        runtime.block_on(service.drain()).unwrap();
    }
}

#[test]
fn entries_reads_each_manifest_once_and_keeps_deleted_rows() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().unwrap();
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    use novarocks_connector_api::connector::{ConnectorIoBytes, ConnectorRequestContext};
    let accepted = ConnectorIoBytes::default();
    let external = ConnectorIoBytes::default();
    let request = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("request")
    .with_physical_read_bytes(
        accepted.child_with_read_sources(ConnectorIoBytes::default(), external.clone()),
    );
    let binding = binding.for_request(request);
    let provider = provider(&binding, &context);
    let reference = reference(
        &warehouse,
        IcebergSystemTableType::Entries,
        Some(SNAPSHOT_ID),
    );
    let splits = manifest_splits(&runtime, &provider, &reference).unwrap();
    assert_eq!(splits.len(), 2);
    let schema =
        system_relation_schema_with_metadata(IcebergSystemTableType::Entries, &warehouse.metadata)
            .unwrap();
    let columns = all_columns(&schema);
    let mut statuses = Vec::new();
    let mut paths = Vec::new();
    for split in splits {
        assert_eq!(split.reference(), &reference);
        let before = accepted.snapshot().unwrap();
        let pages = files_pages(&runtime, &provider, &split, &columns).unwrap();
        assert_eq!(
            accepted.snapshot(),
            Some(before + split.split.manifest().length() as u64)
        );
        assert_eq!(external.snapshot(), accepted.snapshot());
        for page in pages {
            statuses.extend(int_column(&page, 0));
            let file = page[schema.index_of("data_file").unwrap()]
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let values = file
                .column_by_name("file_path")
                .unwrap()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            paths.extend((0..values.len()).map(|i| values.value(i).to_owned()));
        }
    }
    assert_eq!(statuses, vec![Some(1), Some(1), Some(2)]);
    assert_eq!(
        paths,
        vec!["data/a.parquet", "data/b.parquet", "data/c.parquet"]
    );
}

#[test]
fn system_work_units_refuse_foreign_scan_references_before_reading() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().unwrap();
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);
    let original = reference(
        &warehouse,
        IcebergSystemTableType::Snapshots,
        Some(SNAPSHOT_ID),
    );
    let foreign = reference(
        &warehouse,
        IcebergSystemTableType::History,
        Some(SNAPSHOT_ID),
    );
    let split = super::super::IcebergReadSplit::SystemRelation(
        SystemRelationSplit::try_new(original.clone()).unwrap(),
    );
    let error = provider
        .create_page_stream(
            &SystemTableScan::empty_for_test(foreign),
            &split,
            &[],
            &connector_test_turn().1,
        )
        .err()
        .unwrap();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    let manifest_reference = reference(
        &warehouse,
        IcebergSystemTableType::Entries,
        Some(SNAPSHOT_ID),
    );
    let manifest = manifest_splits(&runtime, &provider, &manifest_reference)
        .unwrap()
        .remove(0);
    let split = super::super::IcebergReadSplit::SystemManifest(manifest.split);
    let error = provider
        .create_page_stream(
            &SystemTableScan::empty_for_test(original),
            &split,
            &[],
            &connector_test_turn().1,
        )
        .err()
        .unwrap();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
}

#[test]
fn files_skips_deleted_entries_while_entries_keeps_them() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);

    let entries_reference = reference(
        &warehouse,
        IcebergSystemTableType::Entries,
        Some(SNAPSHOT_ID),
    );
    let specs = warehouse
        .metadata
        .partition_specs_iter()
        .map(|spec| spec.as_ref().clone())
        .collect::<Vec<_>>();
    let entries_schema = system_relation_schema(
        IcebergSystemTableType::Entries,
        warehouse.metadata.current_schema(),
        &specs,
    )
    .expect("schema");
    let pages = single_backend_pages(
        &runtime,
        &provider,
        &entries_reference,
        &all_columns(&entries_schema),
    )
    .expect("pages");
    let columns = &pages[0];
    // Two live entries plus the tombstone the second manifest carries.
    assert_eq!(columns[0].len(), 3);
    assert_eq!(int_column(columns, 0), vec![Some(1), Some(1), Some(2)]);
    // Sequence numbers are inherited from the manifest list entry.
    assert_eq!(
        long_column(columns, 2),
        vec![Some(1), Some(1), Some(1)],
        "data sequence numbers"
    );

    assert_eq!(columns.len(), 6);
    let file = columns[entries_schema.index_of("data_file").unwrap()]
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let paths = file
        .column_by_name("file_path")
        .unwrap()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(paths.value(2), "data/c.parquet");

    let files_reference = reference(&warehouse, IcebergSystemTableType::Files, Some(SNAPSHOT_ID));
    let schema =
        system_relation_schema_with_metadata(IcebergSystemTableType::Files, &warehouse.metadata)
            .unwrap();
    let index = schema.index_of("file_path").unwrap();
    let mut paths = Vec::new();
    for split in manifest_splits(&runtime, &provider, &files_reference).unwrap() {
        for page in files_pages(&runtime, &provider, &split, &all_columns(&schema)).unwrap() {
            paths.extend(string_column(&page, index).into_iter().flatten());
        }
    }
    assert_eq!(paths, ["data/a.parquet", "data/b.parquet"]);
}

#[test]
fn files_streams_one_manifest_split_with_typed_public_bounds() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);

    let mut reader = FrozenMetadataReader::new(&binding, &context);
    let files_reference = reference(&warehouse, IcebergSystemTableType::Files, Some(SNAPSHOT_ID));
    let metadata = runtime
        .block_on(reader.load_metadata(&files_reference))
        .expect("metadata");
    let manifests = runtime
        .block_on(read_snapshot_manifests(
            &mut reader,
            &files_reference,
            &metadata,
        ))
        .expect("manifests")
        .files;

    let scan = SystemTableScan::from_metadata(files_reference.clone(), &metadata).expect("scan");
    let split = SystemManifestSplit::try_new(files_reference, manifests[0].clone()).expect("split");
    let split = TestManifestSplit { scan, split };

    let relation =
        system_relation_schema_with_metadata(IcebergSystemTableType::Files, &warehouse.metadata)
            .expect("schema");
    let pages = files_pages(&runtime, &provider, &split, &all_columns(&relation)).expect("pages");
    let columns = &pages[0];
    assert_eq!(columns.len(), 27);
    assert_eq!(columns[0].len(), 2);
    assert_eq!(
        string_column(columns, 1),
        vec![
            Some("data/a.parquet".to_string()),
            Some("data/b.parquet".to_string())
        ]
    );
    assert_eq!(
        string_column(columns, 2),
        vec![Some("PARQUET".to_string()); 2]
    );
    assert_eq!(int_column(columns, 3), vec![Some(0), Some(0)]);

    let partition = columns[relation.index_of("partition").unwrap()]
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("partition row");
    let region = partition
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("region");
    assert_eq!(region.value(0), "east");

    let bounds = columns[relation.index_of("lower_bounds").unwrap()]
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("typed bounds ROW");
    assert_eq!(
        bounds
            .column_by_name("1")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1,
    );
    assert!(bounds.column_by_name("2").unwrap().is_null(0));
    let metrics = columns[relation.index_of("readable_metrics").unwrap()]
        .as_any()
        .downcast_ref::<arrow::array::LargeBinaryArray>()
        .expect("JSON value");
    use novarocks_functions::json_value::{Kind, Node, Scalar};
    let Kind::Object(metrics) = Node::from_root(metrics.value(0)).unwrap().kind().unwrap() else {
        panic!("readable metrics object");
    };
    let field = metrics
        .entries()
        .map(Result::unwrap)
        .find(|entry| entry.key == Some("id"))
        .unwrap();
    let Kind::Object(field) = field.value.kind().unwrap() else {
        panic!("readable metrics field object");
    };
    let lower = field
        .entries()
        .map(Result::unwrap)
        .find(|entry| entry.key == Some("lower_bound"))
        .unwrap();
    assert!(matches!(
        lower.value.kind().unwrap(),
        Kind::Scalar(Scalar::BigInt(1))
    ));

    assert_eq!(
        long_column(columns, relation.index_of("pos").unwrap()),
        vec![Some(0), Some(1)]
    );
    assert_eq!(
        string_column(columns, relation.index_of("manifest_location").unwrap()),
        vec![Some(manifests[0].path().to_owned()); 2]
    );
    assert_eq!(
        long_column(columns, relation.index_of("added_snapshot_id").unwrap()),
        vec![Some(SNAPSHOT_ID); 2]
    );
}

#[test]
fn files_inherit_first_row_ids_in_physical_order_and_entries_report_raw_values() {
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::optional(
            1,
            "id",
            PrimitiveType::Long.into(),
        ))])
        .build()
        .unwrap();
    let spec = PartitionSpec::unpartition_spec();
    let manifest = Manifest::new(
        crate::iceberg::spec::ManifestMetadata {
            schema: Arc::new(schema),
            schema_id: 0,
            partition_spec: spec.clone(),
            format_version: FormatVersion::V3,
            content: crate::iceberg::spec::ManifestContentType::Data,
        },
        [
            (ManifestStatus::Existing, 10, Some(80)),
            (ManifestStatus::Added, 2, None),
            (ManifestStatus::Deleted, 900, None),
            (ManifestStatus::Added, 3, None),
        ]
        .into_iter()
        .enumerate()
        .map(|(ordinal, (status, record_count, first_row_id))| {
            crate::iceberg::spec::ManifestEntry {
                status,
                snapshot_id: Some(SNAPSHOT_ID),
                sequence_number: Some(1),
                file_sequence_number: Some(1),
                data_file: DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(format!("file:///data/{ordinal}.parquet"))
                    .file_format(DataFileFormat::Parquet)
                    .partition_spec_id(spec.spec_id())
                    .record_count(record_count)
                    .file_size_in_bytes(100)
                    .first_row_id(first_row_id)
                    .build()
                    .unwrap(),
            }
        })
        .collect(),
    );
    for (base, expected) in [
        (Some(100), [Some(80), Some(100), Some(102)]),
        (None, [None, None, None]),
    ] {
        let descriptor = TrinoManifestFile::try_new(TrinoManifestFileParams {
            path: "metadata/data.avro".to_owned(),
            length: 100,
            partition_spec_id: spec.spec_id(),
            content: crate::typed_read::TrinoManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: SNAPSHOT_ID,
            added_files_count: Some(2),
            existing_files_count: Some(1),
            deleted_files_count: Some(1),
            added_rows_count: Some(5),
            existing_rows_count: Some(10),
            deleted_rows_count: Some(900),
            first_row_id: base,
            key_metadata: Vec::new(),
        })
        .unwrap();
        let collect = |kind| {
            let mut position = entry_view::EntryPosition::new(kind, &descriptor);
            let mut rows = Vec::new();
            while position.has_entry(&manifest) {
                if let Some(row) = position.take(&manifest, &descriptor).unwrap() {
                    rows.push((row.ordinal, row.first_row_id));
                }
            }
            rows
        };
        let files = collect(IcebergSystemTableType::Files);
        assert_eq!(files.iter().map(|row| row.0).collect::<Vec<_>>(), [0, 1, 3]);
        assert_eq!(files.iter().map(|row| row.1).collect::<Vec<_>>(), expected);
        let entries = collect(IcebergSystemTableType::Entries);
        assert_eq!(
            entries.iter().map(|row| row.1).collect::<Vec<_>>(),
            [Some(80), None, None, None]
        );
    }
}

#[test]
fn a_uuid_or_snapshot_mismatch_fails_closed_before_any_row() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);
    let schema = system_relation_schema(
        IcebergSystemTableType::Snapshots,
        warehouse.metadata.current_schema(),
        &[],
    )
    .expect("schema");
    let columns = all_columns(&schema);

    let wrong_uuid = IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
        schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
        system_table_type: IcebergSystemTableType::Snapshots,
        metadata_file_location: warehouse.metadata_location.clone(),
        table_uuid: "9d1f4c1e-6a1f-4a0b-9c3a-0f2b6d5e7a11".to_string(),
        snapshot_id: None,
    })
    .expect("reference");
    assert_eq!(
        refusal(single_backend_pages(
            &runtime,
            &provider,
            &wrong_uuid,
            &columns
        ))
        .kind(),
        ConnectorErrorKind::CorruptData
    );

    let missing_snapshot =
        IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
            schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
            system_table_type: IcebergSystemTableType::Manifests,
            metadata_file_location: warehouse.metadata_location.clone(),
            table_uuid: warehouse.metadata.uuid().hyphenated().to_string(),
            snapshot_id: Some(4242),
        })
        .expect("reference");
    assert_eq!(
        refusal(single_backend_pages(
            &runtime,
            &provider,
            &missing_snapshot,
            &[]
        ))
        .kind(),
        ConnectorErrorKind::CorruptData
    );
}

#[test]
fn a_non_empty_manifest_key_metadata_is_rejected() {
    let error = TrinoManifestFile::try_new(TrinoManifestFileParams {
        path: "m0.avro".to_string(),
        length: 128,
        partition_spec_id: 7,
        content: crate::typed_read::system_table::TrinoManifestContent::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: SNAPSHOT_ID,
        added_files_count: Some(1),
        existing_files_count: None,
        deleted_files_count: None,
        added_rows_count: Some(1),
        existing_rows_count: None,
        deleted_rows_count: None,
        first_row_id: None,
        key_metadata: vec![0xAB, 0xCD],
    })
    .expect_err("encrypted manifest");
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn a_distributed_relation_is_refused_by_the_direct_page_source() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);
    let reference = reference(&warehouse, IcebergSystemTableType::Files, Some(SNAPSHOT_ID));
    let error = refusal(single_backend_pages(&runtime, &provider, &reference, &[]));
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
}

#[test]
fn an_unknown_projected_column_is_refused() {
    let schema = test_schema();
    let relation =
        system_relation_schema(IcebergSystemTableType::Refs, &schema, &[]).expect("schema");
    let nested = NestedField::optional(1, "not_a_column", Type::Primitive(PrimitiveType::Long));
    let handle = IcebergColumnHandle::base_column(&nested).expect("handle");
    assert_eq!(
        project_system_relation_columns(&relation, &[handle])
            .expect_err("unknown column")
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    // No projected column at all is a count-only scan, not an error.
    assert!(
        project_system_relation_columns(&relation, &[])
            .expect("count-only")
            .is_empty()
    );
}

fn drain_stream(
    runtime: &tokio::runtime::Runtime,
    stream: &mut OwnedConnectorPageStream,
) -> Vec<Vec<ArrayRef>> {
    use futures::StreamExt;
    runtime.block_on(async {
        let mut pages = Vec::new();
        while let Some(page) = stream.next().await {
            let (_, columns) = page.expect("page").into_columns().expect("columns");
            pages.push(columns);
        }
        pages
    })
}

/// The `$files` split of the warehouse's first manifest, and every column
/// of its relation.
fn first_manifest_split(
    runtime: &tokio::runtime::Runtime,
    binding: &IcebergReadBinding,
    context: &FileReadContext,
    warehouse: &Warehouse,
) -> (TestManifestSplit, Vec<IcebergColumnHandle>) {
    let mut reader = FrozenMetadataReader::new(binding, context);
    let files_reference = reference(warehouse, IcebergSystemTableType::Files, Some(SNAPSHOT_ID));
    let metadata = runtime
        .block_on(reader.load_metadata(&files_reference))
        .expect("metadata");
    let manifests = runtime
        .block_on(read_snapshot_manifests(
            &mut reader,
            &files_reference,
            &metadata,
        ))
        .expect("manifests")
        .files;
    let scan = SystemTableScan::from_metadata(files_reference.clone(), &metadata).expect("scan");
    let split = SystemManifestSplit::try_new(files_reference, manifests[0].clone()).expect("split");
    let columns = scan.columns().to_vec();
    (TestManifestSplit { scan, split }, columns)
}

fn drop_partition_source(warehouse: &mut Warehouse) {
    let schema = Schema::builder()
        .with_schema_id(1)
        .with_fields([Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .expect("schema after dropping region");
    warehouse.metadata = warehouse
        .metadata
        .clone()
        .into_builder(None)
        .add_current_schema(schema)
        .expect("current schema")
        .add_partition_spec(PartitionSpec::unpartition_spec().into_unbound())
        .expect("unpartitioned current spec")
        .set_default_partition_spec(-1)
        .expect("default spec")
        .build()
        .expect("metadata with historical partition")
        .metadata;
    assert!(warehouse.metadata.current_schema().field_by_id(2).is_none());
    assert!(
        warehouse
            .metadata
            .schemas_iter()
            .any(|schema| schema.field_by_id(2).is_some())
    );
    std::fs::write(
        warehouse
            .metadata_location
            .strip_prefix("file://")
            .expect("local metadata"),
        serde_json::to_vec(&warehouse.metadata).expect("metadata json"),
    )
    .expect("metadata write");
}

#[test]
fn renamed_partition_has_one_type_across_alias_connector_frozen_split_and_be() {
    use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().unwrap();
    let mut warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let mut frozen = serde_json::to_value(&warehouse.metadata).unwrap();
    let old = warehouse
        .metadata
        .partition_specs_iter()
        .find(|spec| !spec.fields().is_empty())
        .unwrap();
    let mut renamed = serde_json::to_value(old.as_ref()).unwrap();
    renamed["spec-id"] = serde_json::json!(1);
    renamed["fields"][0]["name"] = serde_json::json!("renamed_region");
    frozen["partition-specs"]
        .as_array_mut()
        .unwrap()
        .push(renamed);
    frozen["default-spec-id"] = serde_json::json!(1);
    warehouse.metadata = serde_json::from_value(frozen).unwrap();
    std::fs::write(
        warehouse.metadata_location.strip_prefix("file://").unwrap(),
        serde_json::to_vec(&warehouse.metadata).unwrap(),
    )
    .unwrap();
    let expected = DataType::Struct(
        vec![Arc::new(Field::new(
            "renamed_region",
            DataType::Utf8View,
            true,
        ))]
        .into(),
    );
    assert_eq!(
        partition_row_type_with_metadata(&warehouse.metadata).unwrap(),
        Some(expected.clone())
    );
    let mut request = |_| Ok(());
    let mut work = |_| Ok(());
    let mut creation =
        ConnectorReadSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut work);
    let alias = crate::metadata_batch_reader::metadata_table_output_columns(
        crate::metadata_batch_reader::MetadataTableType::Files,
        &warehouse.metadata,
        &mut creation,
    )
    .unwrap();
    let alias = crate::metadata_batch_reader::metadata_output_schema(&alias).unwrap();
    let connector_schema =
        system_relation_schema_with_metadata(IcebergSystemTableType::Files, &warehouse.metadata)
            .unwrap();
    assert_eq!(alias.fields(), connector_schema.fields());
    assert_eq!(
        connector_schema
            .field_with_name("partition")
            .unwrap()
            .data_type(),
        &expected
    );
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    assert_eq!(split.scan.partitions().field_ids(), vec![1000]);
    assert_eq!(
        split
            .scan
            .source_schema()
            .field_with_name("partition")
            .unwrap()
            .data_type(),
        &expected,
    );
    let be = FilesSplitRelation::of(&split.scan, &split, &columns).unwrap();
    assert_eq!(be.scan.source_schema().fields(), connector_schema.fields());
    let pages = files_pages(&runtime, &provider(&binding, &context), &split, &columns).unwrap();
    let partition = pages[0][connector_schema.index_of("partition").unwrap()]
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(
        partition
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(0),
        "east"
    );
}

fn assert_metadata_columns_compile(
    kind: IcebergSystemTableType,
    columns: &[IcebergColumnHandle],
    schema: &SchemaRef,
) {
    use novarocks_scalar_types::{CompilePhase, PureCompileControl};
    struct Active;
    impl PureCompileControl for Active {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let mut checkpoints = CompileCheckpoints::try_new(&Active, CompilePhase::LowerProgram).unwrap();
    for (column, field) in columns.iter().zip(schema.fields()) {
        system_column_field_for_compile(
            kind,
            column,
            field,
            system_column_domain(kind, field.name()),
            &mut checkpoints,
        )
        .unwrap();
    }
    checkpoints.finish().unwrap();
}

fn assert_historical_manifest_summary(
    runtime: &tokio::runtime::Runtime,
    provider: &IcebergSystemTableProvider,
    warehouse: &Warehouse,
    expected: &str,
    count: usize,
) {
    let reference = reference(
        warehouse,
        IcebergSystemTableType::Manifests,
        Some(SNAPSHOT_ID),
    );
    let schema = system_relation_schema_with_metadata(
        IcebergSystemTableType::Manifests,
        &warehouse.metadata,
    )
    .unwrap();
    let pages = single_backend_pages(runtime, provider, &reference, &all_columns(&schema)).unwrap();
    let summaries = pages[0][11].as_any().downcast_ref::<ListArray>().unwrap();
    for ordinal in 0..count {
        let value = summaries.value(ordinal);
        let fields = value.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(
            fields
                .column(2)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(0),
            expected
        );
    }
}

#[test]
fn dropped_partition_source_is_absent_from_all_metadata_authors_and_runtime() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().unwrap();
    let mut warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    drop_partition_source(&mut warehouse);
    use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    let specs = warehouse
        .metadata
        .partition_specs_iter()
        .map(|spec| spec.as_ref().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        partition_row_type_with_metadata(&warehouse.metadata).unwrap(),
        None
    );
    assert_eq!(
        partition_row_type(warehouse.metadata.current_schema(), &specs).unwrap(),
        None
    );
    for (kind, catalog_kind, count) in [
        (
            IcebergSystemTableType::Files,
            crate::metadata_batch_reader::MetadataTableType::Files,
            26,
        ),
        (
            IcebergSystemTableType::Entries,
            crate::metadata_batch_reader::MetadataTableType::LogicalIcebergMetadata,
            6,
        ),
    ] {
        let schema = system_relation_schema_with_metadata(kind, &warehouse.metadata).unwrap();
        assert_eq!(schema.fields().len(), count);
        assert!(schema.field_with_name("partition").is_err());
        let columns = system_relation_columns_with_metadata(kind, &warehouse.metadata).unwrap();
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
        let alias = crate::metadata_batch_reader::metadata_table_output_columns(
            catalog_kind,
            &warehouse.metadata,
            &mut creation,
        )
        .unwrap();
        let alias = crate::metadata_batch_reader::metadata_output_schema(&alias).unwrap();
        let borrowed = columns.iter().collect::<Vec<_>>();
        let public =
            publish_read_schema_with_metadata(kind, &borrowed, &warehouse.metadata, &mut creation)
                .unwrap();
        assert_eq!(alias.fields(), schema.fields());
        assert_eq!(public.schema().fields(), schema.fields());
        assert_metadata_columns_compile(kind, &columns, &schema);
    }
    let provider = provider(&binding, &context);
    let entries = reference(
        &warehouse,
        IcebergSystemTableType::Entries,
        Some(SNAPSHOT_ID),
    );
    let schema =
        system_relation_schema_with_metadata(IcebergSystemTableType::Entries, &warehouse.metadata)
            .unwrap();
    let pages = single_backend_pages(&runtime, &provider, &entries, &all_columns(&schema)).unwrap();
    assert_eq!(pages[0].len(), 6);
    assert_eq!(pages[0][0].len(), 3);
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    assert!(split.scan.partitions().field_ids().is_empty());
    assert!(
        split
            .scan
            .source_schema()
            .field_with_name("partition")
            .is_err()
    );
    let pages = files_pages(&runtime, &provider, &split, &columns).unwrap();
    assert_eq!(pages[0].len(), 26);
    assert_historical_manifest_summary(&runtime, &provider, &warehouse, "east", 1);
}

/// Real Avro facts retain the same source through Int -> Long -> removal.
/// Both physical literal widths occur under the same spec in one snapshot.
async fn build_promoted_partition_warehouse(dir: &Path, binding: IcebergReadBinding) -> Warehouse {
    let location = format!("file://{}", dir.display());
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let schema = |id, region| {
        let mut fields = vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))];
        if let Some(region) = region {
            fields.push(Arc::new(NestedField::optional(
                2,
                "region",
                Type::Primitive(region),
            )));
        }
        Schema::builder()
            .with_schema_id(id)
            .with_fields(fields)
            .build()
            .unwrap()
    };
    let old = schema(0, Some(PrimitiveType::Int));
    let promoted = schema(1, Some(PrimitiveType::Long));
    let dropped = schema(2, None);
    let spec = identity_spec(&old, 0, "region");
    let file_io = crate::fs_io::build_file_io_for_location(&location, binding);
    let mut manifests = Vec::new();
    for (epoch, physical_schema, values) in [
        (0, old.clone(), vec![Literal::int(-7)]),
        (
            1,
            promoted.clone(),
            vec![Literal::long(-7), Literal::long(3_000_000_000_i64)],
        ),
    ] {
        let path = format!("{location}/metadata/epoch-{epoch}.avro");
        let mut writer = ManifestWriterBuilder::new(
            file_io.new_output(&path).unwrap(),
            Some(SNAPSHOT_ID),
            Arc::new(physical_schema),
            spec.clone(),
        )
        .build_v2_data();
        for (ordinal, value) in values.into_iter().enumerate() {
            let file = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!("data/{epoch}-{ordinal}.parquet"))
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::from_iter([Some(value)]))
                .partition_spec_id(0)
                .record_count(1)
                .file_size_in_bytes(128)
                .build()
                .unwrap();
            writer.add_file(file, epoch + 1).unwrap();
        }
        let mut manifest = writer.write_manifest_file().await.unwrap();
        manifest.sequence_number = epoch + 1;
        manifest.min_sequence_number = epoch + 1;
        manifests.push(manifest);
    }
    let manifest_list_path = format!("{location}/metadata/snap-{SNAPSHOT_ID}.avro");
    let mut writer = ManifestListWriter::v2(
        file_io
            .new_output(&manifest_list_path)
            .unwrap()
            .writer()
            .await
            .unwrap(),
        SNAPSHOT_ID,
        None,
        SNAPSHOT_SEQUENCE_NUMBER,
    );
    writer.add_manifests(manifests.into_iter()).unwrap();
    writer.close().await.unwrap();
    let snapshot = Snapshot::builder()
        .with_snapshot_id(SNAPSHOT_ID)
        .with_sequence_number(SNAPSHOT_SEQUENCE_NUMBER)
        .with_timestamp_ms(1_700_000_000_000)
        .with_manifest_list(manifest_list_path)
        .with_schema_id(2)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    let metadata = TableMetadataBuilder::new(
        old,
        spec.into_unbound(),
        SortOrder::unsorted_order(),
        location,
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .add_current_schema(promoted)
    .unwrap()
    .add_current_schema(dropped)
    .unwrap()
    .add_partition_spec(PartitionSpec::unpartition_spec().into_unbound())
    .unwrap()
    .set_default_partition_spec(-1)
    .unwrap()
    .add_snapshot(snapshot)
    .unwrap()
    .set_ref(
        "main",
        SnapshotReference::new(
            SNAPSHOT_ID,
            SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        ),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let metadata_location = format!("file://{}/metadata/frozen.metadata.json", dir.display());
    std::fs::write(
        dir.join("metadata/frozen.metadata.json"),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
    Warehouse {
        metadata_location,
        metadata,
    }
}

#[test]
fn dropped_promoted_partition_source_has_no_canonical_slot_or_output_column() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().unwrap();
    let warehouse = runtime.block_on(build_promoted_partition_warehouse(
        dir.path(),
        binding.clone(),
    ));
    use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    let specs = warehouse
        .metadata
        .partition_specs_iter()
        .map(|spec| spec.as_ref().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        partition_row_type_with_metadata(&warehouse.metadata).unwrap(),
        None
    );
    assert_eq!(
        partition_row_type(warehouse.metadata.current_schema(), &specs).unwrap(),
        None
    );
    for (kind, catalog_kind, count) in [
        (
            IcebergSystemTableType::Files,
            crate::metadata_batch_reader::MetadataTableType::Files,
            26,
        ),
        (
            IcebergSystemTableType::Entries,
            crate::metadata_batch_reader::MetadataTableType::LogicalIcebergMetadata,
            6,
        ),
    ] {
        let schema = system_relation_schema_with_metadata(kind, &warehouse.metadata).unwrap();
        assert_eq!(schema.fields().len(), count);
        assert!(schema.field_with_name("partition").is_err());
        let columns = system_relation_columns_with_metadata(kind, &warehouse.metadata).unwrap();
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut work,
        );
        let alias = crate::metadata_batch_reader::metadata_table_output_columns(
            catalog_kind,
            &warehouse.metadata,
            &mut creation,
        )
        .unwrap();
        let alias = crate::metadata_batch_reader::metadata_output_schema(&alias).unwrap();
        let borrowed = columns.iter().collect::<Vec<_>>();
        let public =
            publish_read_schema_with_metadata(kind, &borrowed, &warehouse.metadata, &mut creation)
                .unwrap();
        assert_eq!(alias.fields(), schema.fields());
        assert_eq!(public.schema().fields(), schema.fields());
        assert_metadata_columns_compile(kind, &columns, &schema);
    }
    let provider = provider(&binding, &context);
    let entries = reference(
        &warehouse,
        IcebergSystemTableType::Entries,
        Some(SNAPSHOT_ID),
    );
    let schema =
        system_relation_schema_with_metadata(IcebergSystemTableType::Entries, &warehouse.metadata)
            .unwrap();
    let pages = single_backend_pages(&runtime, &provider, &entries, &all_columns(&schema)).unwrap();
    assert_eq!(pages[0].len(), 6);
    assert_eq!(pages[0][0].len(), 3);
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    assert!(split.scan.partitions().field_ids().is_empty());
    assert!(
        split
            .scan
            .source_schema()
            .field_with_name("partition")
            .is_err()
    );
    let pages = files_pages(&runtime, &provider, &split, &columns).unwrap();
    assert_eq!(pages[0].len(), 26);
    assert_historical_manifest_summary(&runtime, &provider, &warehouse, "-7", 2);
}

#[test]
fn historical_partition_normalization_preserves_unrelated_literal_rejection() {
    let field = Arc::new(Field::new("region", DataType::Int64, true));
    let declaration = DataType::Struct(vec![field].into());
    let bad = vec![Some(Literal::string("-7"))];
    assert_eq!(
        partition_struct_array(&declaration, &[&bad])
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::CorruptData
    );
    let declaration =
        DataType::Struct(vec![Arc::new(Field::new("region", DataType::Float64, true))].into());
    let old = vec![Some(Literal::float(1.5_f32))];
    let values = partition_struct_array(&declaration, &[&old]).unwrap();
    let values = values.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        values
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        1.5
    );
}

#[test]
fn frozen_files_split_rejects_unknown_specs_and_foreign_projection_before_io() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    assert!(FilesSplitRelation::of(&split.scan, &split, &columns).is_ok());
    let foreign_scan = SystemTableScan::empty_for_test(split.reference().clone());
    assert_eq!(
        FilesSplitRelation::of(&foreign_scan, &split, &columns)
            .err()
            .unwrap()
            .kind(),
        ConnectorErrorKind::InvalidRequest,
    );
    let bad_column = IcebergColumnHandle::base_column(&NestedField::optional(
        1,
        "content",
        Type::Primitive(PrimitiveType::Long),
    ))
    .unwrap();
    assert_eq!(
        FilesSplitRelation::of(&split.scan, &split, &[bad_column])
            .err()
            .unwrap()
            .kind(),
        ConnectorErrorKind::InvalidRequest,
    );
}

struct ManifestReadFailureSpawner {
    kind: novarocks_fs::FileErrorKind,
    message: &'static str,
    attempts: std::sync::atomic::AtomicUsize,
}

impl FileIoSpawner for ManifestReadFailureSpawner {
    fn spawn(
        &self,
        _task: novarocks_fs::FileIoFuture,
    ) -> novarocks_fs::FileResult<novarocks_fs::FileIoJob> {
        self.attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(novarocks_fs::FileError::new(self.kind, self.message))
    }
}

fn assert_manifest_stream_preserves_failure(
    runtime: &tokio::runtime::Runtime,
    binding: &IcebergReadBinding,
    context: &FileReadContext,
    split: &TestManifestSplit,
    columns: &[IcebergColumnHandle],
    original: &ConnectorError,
) {
    assert!(original.message().contains(split.manifest().path()));
    assert!(!original.message().contains("hint:"));
    for history in [false, true] {
        let scan = SystemTableScan::from_facts(
            split.reference().clone(),
            split.scan.format_version(),
            split.scan.table_schema().clone(),
            split.scan.partition_specs().values().cloned(),
            history,
        )
        .unwrap();
        let (host, turn) = connector_test_turn();
        let stream = provider(binding, context)
            .create_manifest_page_stream(&scan, split, columns, &turn)
            .expect("manifest page stream");
        let mut stream = DrivenStream::new(runtime, stream, host);
        let actual = match stream.next_page() {
            Err(error) => error,
            Ok(_) => panic!("manifest failure must precede any page"),
        };
        assert!(stream.is_finished());
        stream.close().expect("manifest read physically exited");

        assert_eq!(actual.kind(), original.kind());
        assert_eq!(
            actual.retryable_before_progress(),
            original.retryable_before_progress()
        );
        assert_eq!(
            actual.table_object_binding_failure(),
            original.table_object_binding_failure()
        );
        // Full equality also checks the private cleanup/binding facts.
        // Only the diagnostic suffix may differ from the actual reader.
        assert_eq!(
            actual
                .clone()
                .map_message(|_| original.message().to_owned()),
            *original
        );
        if history {
            assert!(actual.message().starts_with(original.message()));
            let suffix = &actual.message()[original.message().len()..];
            assert!(suffix.contains("hint: this table has had Variant columns"));
            assert!(suffix.contains("may be related"));
            assert!(suffix.contains("docs/guides/zh/user-guide/connectors/iceberg/variant.md"));
        } else {
            assert_eq!(actual, *original, "no Variant history adds no hint");
        }
    }
}

fn injected_manifest_read_preserves_failure(
    kind: novarocks_fs::FileErrorKind,
    message: &'static str,
) {
    let (runtime, binding, mut context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    assert!(
        !files_pages(&runtime, &provider(&binding, &context), &split, &columns)
            .expect("the real manifest is initially readable")
            .is_empty()
    );

    // Install the failing dispatch only after all setup reads. Each
    // remaining read is the exact local manifest named by this split.
    let spawner = Arc::new(ManifestReadFailureSpawner {
        kind,
        message,
        attempts: std::sync::atomic::AtomicUsize::new(0),
    });
    let service = route_reads_through(&mut context, spawner.clone());
    let original = runtime
        .block_on(
            FrozenMetadataReader::new(&binding, &context).load_manifest(
                split.manifest(),
                *uuid::Uuid::parse_str(split.reference().table_uuid())
                    .unwrap()
                    .as_bytes(),
            ),
        )
        .expect_err("manifest read dispatch is injected to fail");
    assert!(original.message().contains(message));
    // The pre-existing metadata reader deliberately maps both storage
    // permission and transient read failures to retryable Unavailable.
    assert_eq!(original.kind(), ConnectorErrorKind::Unavailable);
    assert!(original.retryable_before_progress());
    assert_manifest_stream_preserves_failure(
        &runtime, &binding, &context, &split, &columns, &original,
    );
    assert_eq!(
        spawner.attempts.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "the raw reader and both history branches must hit the injected read"
    );
    runtime.block_on(service.drain()).unwrap();
}

#[test]
fn files_manifest_permission_failure_preserves_facts_and_adds_only_history_hint() {
    injected_manifest_read_preserves_failure(
        novarocks_fs::FileErrorKind::Permission,
        "injected permission denial reading the selected manifest",
    );
}

#[test]
fn files_manifest_network_failure_preserves_facts_and_adds_only_history_hint() {
    injected_manifest_read_preserves_failure(
        novarocks_fs::FileErrorKind::Transient,
        "injected connection reset reading the selected manifest",
    );
}

#[test]
fn files_manifest_corrupt_avro_preserves_facts_and_adds_only_history_hint() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    assert!(
        !files_pages(&runtime, &provider(&binding, &context), &split, &columns)
            .expect("the real manifest is initially readable")
            .is_empty()
    );
    let path = split.manifest().path().strip_prefix("file://").unwrap();
    let length = std::fs::metadata(path).expect("manifest metadata").len();
    // Keep the frozen file length valid so this reaches the real Avro
    // parser rather than failing an unrelated short-read contract.
    std::fs::write(path, vec![0; usize::try_from(length).unwrap()])
        .expect("replace the actual manifest with corrupt Avro");
    let original = runtime
        .block_on(
            FrozenMetadataReader::new(&binding, &context).load_manifest(
                split.manifest(),
                *uuid::Uuid::parse_str(split.reference().table_uuid())
                    .unwrap()
                    .as_bytes(),
            ),
        )
        .expect_err("the real manifest bytes are corrupt");
    assert_eq!(original.kind(), ConnectorErrorKind::CorruptData);
    assert!(!original.retryable_before_progress());
    assert!(original.message().contains("is invalid"));
    assert_manifest_stream_preserves_failure(
        &runtime, &binding, &context, &split, &columns, &original,
    );
}

#[test]
fn every_single_backend_stream_cooperates_and_emits_its_pages() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = provider(&binding, &context);
    let specs = warehouse
        .metadata
        .partition_specs_iter()
        .map(|spec| spec.as_ref().clone())
        .collect::<Vec<_>>();
    for relation in [
        IcebergSystemTableType::Snapshots,
        IcebergSystemTableType::History,
        IcebergSystemTableType::Refs,
        IcebergSystemTableType::Manifests,
    ] {
        let reference = reference(&warehouse, relation, Some(SNAPSHOT_ID));
        let schema = system_relation_schema(relation, warehouse.metadata.current_schema(), &specs)
            .expect("schema");
        let columns = all_columns(&schema);
        // The expired host turn makes every page's original cooperation
        // point yield once, including the first page.
        let (mut host, turn) = connector_test_turn();
        host.begin(Instant::now());
        let mut stream = provider
            .create_page_stream(
                &SystemTableScan::from_metadata(reference.clone(), &warehouse.metadata).unwrap(),
                &super::super::IcebergReadSplit::SystemRelation(
                    SystemRelationSplit::try_new(reference.clone()).unwrap(),
                ),
                &canonical_columns(
                    &SystemTableScan::empty_for_test(reference.clone()),
                    &columns,
                ),
                &turn,
            )
            .expect("page stream");
        let streamed = drain_stream(&runtime, &mut stream);
        runtime
            .block_on(stream.close())
            .expect("closing a drained stream");

        assert!(!streamed.is_empty(), "{relation:?} has rows");
        let pages = streamed.len() as u64;
        assert_eq!(host.observation().yields(), pages, "{relation:?}");
    }
}

#[test]
fn a_files_split_stream_reads_nothing_until_polled_then_reads_its_one_manifest() {
    use futures::StreamExt as _;

    let (runtime, binding, mut context) = runtime_and_binding();
    let dir = tempfile::tempdir().expect("tempdir");
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    let expected =
        files_pages(&runtime, &provider(&binding, &context), &split, &columns).expect("pages");

    let spawner = GatedFileIoSpawner::closed(runtime.handle().clone());
    let service = route_reads_through(&mut context, spawner.clone());
    let (mut host, turn) = connector_test_turn();
    let mut stream = provider(&binding, &context)
        .create_manifest_page_stream(&split.scan, &split, &columns, &turn)
        .expect("page stream");
    assert_eq!(spawner.started(), 0, "creating the stream reads nothing");
    spawner.release(64);
    begin_test_turn(&mut host);
    let streamed = drain_stream(&runtime, &mut stream);
    assert_eq!(spawner.started(), 1, "one read of the split's manifest");
    assert_eq!(streamed, expected);
    runtime
        .block_on(stream.close())
        .expect("closing a drained stream");
    runtime.block_on(service.drain()).unwrap();

    let provider = IcebergSystemTableProvider::new(binding, context, NonZeroUsize::new(1).unwrap());
    let file_path = columns
        .iter()
        .find(|column| column.base_column_identity().name() == "file_path")
        .unwrap();
    let mut narrow = provider
        .create_manifest_page_stream(&split.scan, &split, std::slice::from_ref(file_path), &turn)
        .unwrap();
    let first = runtime.block_on(narrow.next()).unwrap().unwrap();
    assert_eq!(first.position_count(), 1);
    assert_eq!(first.channel_count(), 1);
    let (_, columns) = first.into_columns().unwrap();
    assert_eq!(
        string_column(&columns, 0),
        [Some("data/a.parquet".to_owned())]
    );
    assert_eq!(narrow.metrics().completed_positions, 1);
    runtime.block_on(narrow.close()).unwrap();
    runtime.block_on(service.drain()).unwrap();
    assert_eq!(spawner.started(), 2);
}

#[test]
fn zero_column_manifest_streams_count_exactly_their_visible_rows() {
    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().unwrap();
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let provider = IcebergSystemTableProvider::new(binding, context, NonZeroUsize::new(1).unwrap());
    for (relation, expected) in [
        (IcebergSystemTableType::Files, [2, 0]),
        (IcebergSystemTableType::Entries, [2, 1]),
    ] {
        let reference = reference(&warehouse, relation, Some(SNAPSHOT_ID));
        let splits = manifest_splits(&runtime, &provider, &reference).unwrap();
        assert_eq!(splits.len(), expected.len());
        for (split, expected) in splits.into_iter().zip(expected) {
            let (host, turn) = connector_test_turn();
            let stream = provider
                .create_page_stream(
                    &split.scan,
                    &super::super::IcebergReadSplit::SystemManifest(split.split),
                    &[],
                    &turn,
                )
                .unwrap();
            let mut stream = DrivenStream::new(&runtime, stream, host);
            let mut positions = 0;
            while let Some(page) = stream.next_page().unwrap() {
                assert_eq!(page.channel_count(), 0);
                assert_eq!(page.position_count(), 1);
                positions += page.position_count();
            }
            assert_eq!(positions, expected, "{relation:?}");
            assert_eq!(stream.metrics().completed_positions, expected as u64);
            stream.close().unwrap();
        }
    }
}

#[test]
fn files_entry_cooperation_counts_filtered_entries_and_preserves_original_cancellation() {
    use std::task::{Context, Poll, Waker};

    let (runtime, binding, context) = runtime_and_binding();
    let dir = tempfile::tempdir().unwrap();
    let warehouse = runtime.block_on(build_warehouse(dir.path(), binding.clone()));
    let (split, columns) = first_manifest_split(&runtime, &binding, &context, &warehouse);
    let original = runtime
        .block_on(
            FrozenMetadataReader::new(&binding, &context).load_manifest(
                split.manifest(),
                *uuid::Uuid::parse_str(split.reference().table_uuid())
                    .unwrap()
                    .as_bytes(),
            ),
        )
        .unwrap();
    let fixture = Manifest::new(
        original.metadata().clone(),
        (0..6)
            .map(|ordinal| {
                let mut entry = original.entries()[0].as_ref().clone();
                entry.status = if ordinal < 4 {
                    ManifestStatus::Deleted
                } else {
                    ManifestStatus::Added
                };
                entry
            })
            .collect(),
    );
    let source = |context: FileReadContext, turn: ConnectorTurn| {
        entry_pages::EntryPages::new(
            FilesSplitRelation::of(&split.scan, &split, &columns).unwrap(),
            fixture.clone(),
            context,
            turn,
            NonZeroUsize::new(2).unwrap(),
            0,
            None,
        )
    };
    let mut cx = Context::from_waker(Waker::noop());
    let canceled_context = FileReadContext {
        cancellation: context.cancellation.child(),
        ..context.clone()
    };
    let (mut host, turn) = connector_test_turn();
    host.begin(Instant::now());
    let mut canceled = source(canceled_context.clone(), turn);
    // One cooperation before scanning, then one after two filtered entries.
    assert!(canceled.poll_next_page(&mut cx).is_pending());
    assert!(canceled.poll_next_page(&mut cx).is_pending());
    assert_eq!(host.observation().yields(), 2);
    assert_eq!(canceled.metrics().completed_positions, 0);
    assert!(!canceled.is_exhausted());

    canceled_context.cancellation.cancel();
    let original_error =
        crate::file_reader::map_file_error(canceled_context.check_active().unwrap_err());
    let Poll::Ready(Err(error)) = canceled.poll_next_page(&mut cx) else {
        panic!("canceling the original input must stop the next entry");
    };
    assert_eq!(error.kind(), original_error.kind());
    assert_eq!(error.message(), original_error.message());
    assert_eq!(canceled.metrics().completed_positions, 0);
    assert_eq!(host.observation().yields(), 2);

    let (mut host, turn) = connector_test_turn();
    host.begin(Instant::now());
    let mut resumed = source(context, turn);
    for _ in 0..3 {
        assert!(resumed.poll_next_page(&mut cx).is_pending());
    }
    let Poll::Ready(Ok(Some(page))) = resumed.poll_next_page(&mut cx) else {
        panic!("the admitted original page must follow both filtered ranges");
    };
    assert_eq!(host.observation().yields(), 3);
    assert_eq!(page.position_count(), 2);
    let (_, arrays) = page.into_columns().unwrap();
    let pos = split.scan.source_schema().index_of("pos").unwrap();
    assert_eq!(long_column(&arrays, pos), [Some(4), Some(5)]);
    assert!(matches!(
        resumed.poll_next_page(&mut cx),
        Poll::Ready(Ok(None))
    ));
    assert!(resumed.is_exhausted());
}
