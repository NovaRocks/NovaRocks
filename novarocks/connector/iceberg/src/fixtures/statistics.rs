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

//! Table metadata and Puffin statistics files for tests of statistics lookup,
//! merging and carrying.
//!
//! Sketch bodies are computed from the given values, so a test can assert the
//! NDV of a merged body against the values it wrote. A registration starts as an
//! exact copy of the file; tests change it to describe a mismatch.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};

use novarocks_fs::{
    FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
};

use crate::access_binding::IcebergReadBinding;
use crate::fs_io::{TEST_STORAGE_REQUESTS, TestStorageRequest};
use crate::iceberg::io::FileIO;
use crate::iceberg::puffin::{APACHE_DATASKETCHES_THETA_V1, Blob, CompressionCodec, PuffinWriter};
use crate::iceberg::spec::{
    BlobMetadata, FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema,
    Snapshot, SortOrder, StatisticsFile, Summary, TableMetadata, TableMetadataBuilder, Type,
};
use crate::stats_loader::NDV_PROPERTY;

/// A schema of optional top-level columns, in field id order.
pub(crate) fn schema(columns: &[(i32, &str, PrimitiveType)]) -> Schema {
    Schema::builder()
        .with_fields(columns.iter().map(|(id, name, primitive)| {
            Arc::new(NestedField::optional(
                *id,
                *name,
                Type::Primitive(primitive.clone()),
            ))
        }))
        .build()
        .unwrap()
}

/// One snapshot of a test table. Its sequence number equals its id.
#[derive(Clone)]
pub(crate) struct SnapshotSpec {
    id: i64,
    parent: Option<i64>,
    operation: Operation,
    schema: i32,
    total_records: Option<u64>,
}

impl SnapshotSpec {
    pub(crate) fn append(id: i64, parent: Option<i64>) -> Self {
        Self {
            id,
            parent,
            operation: Operation::Append,
            schema: 0,
            total_records: None,
        }
    }

    pub(crate) fn with_operation(mut self, operation: Operation) -> Self {
        self.operation = operation;
        self
    }

    /// Position of this snapshot's schema in the table's schema list.
    pub(crate) fn with_schema(mut self, schema: i32) -> Self {
        self.schema = schema;
        self
    }

    pub(crate) fn with_total_records(mut self, total_records: u64) -> Self {
        self.total_records = Some(total_records);
        self
    }
}

/// Snapshots 1..=len, each the child of the one before.
pub(crate) fn linear(len: i64) -> Vec<SnapshotSpec> {
    (1..=len)
        .map(|id| SnapshotSpec::append(id, (id > 1).then(|| id - 1)))
        .collect()
}

/// A table whose main branch is the last snapshot and whose current schema is
/// the last schema. The first schema must number its fields from 1 without gaps,
/// because creating a table assigns fresh ids.
pub(crate) fn table_metadata(
    location: &str,
    schemas: &[Schema],
    snapshots: &[SnapshotSpec],
    statistics: Vec<StatisticsFile>,
) -> TableMetadata {
    let mut builder = TableMetadataBuilder::new(
        schemas[0].clone(),
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        location.to_string(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap();
    for schema in &schemas[1..] {
        builder = builder.add_current_schema(schema.clone()).unwrap();
    }
    for spec in snapshots {
        let additional_properties = spec
            .total_records
            .map(|rows| ("total-records".to_string(), rows.to_string()))
            .into_iter()
            .collect();
        let snapshot = Snapshot::builder()
            .with_snapshot_id(spec.id)
            .with_parent_snapshot_id(spec.parent)
            .with_sequence_number(spec.id)
            .with_timestamp_ms(1_700_000_000_000 + spec.id)
            .with_manifest_list(format!("{location}/metadata/snapshot-{}.avro", spec.id))
            .with_summary(Summary {
                operation: spec.operation.clone(),
                additional_properties,
            })
            .with_schema_id(spec.schema)
            .build();
        builder = builder.set_branch_snapshot(snapshot, "main").unwrap();
    }
    for file in statistics {
        builder = builder.set_statistics(file);
    }
    let metadata = builder.build().unwrap().metadata;
    for schema in schemas {
        assert!(
            metadata
                .schemas_iter()
                .any(|stored| stored.as_struct() == schema.as_struct()),
            "the table must keep the field ids the test names"
        );
    }
    metadata
}

/// The same table with only the given snapshots loaded, as when a catalog
/// returns referenced snapshots alone.
pub(crate) fn with_only_snapshots(metadata: &TableMetadata, kept: &[i64]) -> TableMetadata {
    edit_snapshots(metadata, |snapshots| {
        snapshots.retain(|snapshot| kept.contains(&snapshot["snapshot-id"].as_i64().unwrap()));
    })
}

/// The same table with one parent link rewritten, which may form a cycle.
pub(crate) fn with_parent(metadata: &TableMetadata, snapshot: i64, parent: i64) -> TableMetadata {
    edit_snapshots(metadata, |snapshots| {
        for entry in snapshots {
            if entry["snapshot-id"].as_i64() == Some(snapshot) {
                entry["parent-snapshot-id"] = parent.into();
            }
        }
    })
}

fn edit_snapshots(
    metadata: &TableMetadata,
    edit: impl FnOnce(&mut Vec<serde_json::Value>),
) -> TableMetadata {
    let mut json = serde_json::to_value(metadata).unwrap();
    edit(json["snapshots"].as_array_mut().unwrap());
    serde_json::from_value(json).unwrap()
}

/// A compact Theta sketch of INTEGER values, as a write or ANALYZE computes it.
pub(crate) fn theta(values: impl IntoIterator<Item = i32>) -> bytes::Bytes {
    use arrow::array::{ArrayRef, BinaryArray, Int32Array};
    use arrow::datatypes::DataType;
    use novarocks_functions::{AggregateInputBatch, TypedAggregateFamily, TypedAggregateKernel};
    let family = novarocks_iceberg_functions::IcebergThetaAggregateFamily::try_new().unwrap();
    let signature = family.resolve_signature(&[DataType::Int32]).unwrap();
    let kernel = family.prepare(&signature, &Default::default()).unwrap();
    let input: ArrayRef = Arc::new(Int32Array::from_iter_values(values));
    let batch = AggregateInputBatch::try_new(Some(&input), input.len()).unwrap();
    let update = kernel.prepare_update(&batch).unwrap();
    let mut state = kernel.create_state().unwrap();
    for row in 0..input.len() {
        kernel.update_row(&mut state, &update, row).unwrap();
    }
    let result = kernel.build_final(std::iter::once(&state)).unwrap();
    bytes::Bytes::copy_from_slice(
        result
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0),
    )
}

/// One sketch to store in a statistics file.
pub(crate) struct SketchSpec {
    fields: Vec<i32>,
    body: Vec<u8>,
    measured_on: Option<i64>,
    properties: HashMap<String, String>,
}

impl SketchSpec {
    /// A column's sketch of the given values, with its `ndv` written.
    pub(crate) fn column(field: i32, values: impl IntoIterator<Item = i32>) -> Self {
        let body = theta(values);
        let ndv = novarocks_iceberg_functions::estimate_compact_theta(&body).unwrap() as u64;
        Self {
            fields: vec![field],
            body: body.to_vec(),
            measured_on: None,
            properties: HashMap::from([(NDV_PROPERTY.to_string(), ndv.to_string())]),
        }
    }

    pub(crate) fn over_fields(mut self, fields: &[i32]) -> Self {
        self.fields = fields.to_vec();
        self
    }

    pub(crate) fn with_body(mut self, body: &[u8]) -> Self {
        self.body = body.to_vec();
        self
    }

    pub(crate) fn without_ndv(mut self) -> Self {
        self.properties.remove(NDV_PROPERTY);
        self
    }

    pub(crate) fn with_property(mut self, key: &str, value: &str) -> Self {
        self.properties.insert(key.to_string(), value.to_string());
        self
    }

    /// Records that the sketch was computed on an earlier snapshot than the one
    /// its file is registered for.
    pub(crate) fn measured_on(mut self, snapshot: i64) -> Self {
        self.measured_on = Some(snapshot);
        self
    }
}

/// File access under a test directory, over the crate's real storage adapter.
pub(crate) fn local_file_io(directory: &Path) -> FileIO {
    let runtime = tokio::runtime::Handle::current();
    let binding = IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime)),
    );
    crate::fs_io::build_file_io_for_location(&local_path(directory, ""), binding)
}

pub(crate) fn local_path(directory: &Path, name: &str) -> String {
    format!("file://{}", directory.join(name).display())
}

/// Writes a Puffin file and returns a registration that matches it exactly.
pub(crate) async fn write_statistics(
    file_io: &FileIO,
    path: &str,
    snapshot_id: i64,
    sketches: Vec<SketchSpec>,
) -> StatisticsFile {
    let mut writer = PuffinWriter::new(&file_io.new_output(path).unwrap(), HashMap::new(), false)
        .await
        .unwrap();
    let mut blob_metadata = Vec::new();
    for sketch in sketches {
        let measured_on = sketch.measured_on.unwrap_or(snapshot_id);
        blob_metadata.push(BlobMetadata {
            r#type: APACHE_DATASKETCHES_THETA_V1.to_string(),
            snapshot_id: measured_on,
            sequence_number: measured_on,
            fields: sketch.fields.clone(),
            properties: sketch.properties.clone(),
        });
        let blob = Blob::builder()
            .r#type(APACHE_DATASKETCHES_THETA_V1.to_string())
            .fields(sketch.fields)
            .snapshot_id(measured_on)
            .sequence_number(measured_on)
            .data(sketch.body)
            .properties(sketch.properties)
            .build();
        writer.add(blob, CompressionCodec::None).await.unwrap();
    }
    writer.close().await.unwrap();
    let bytes = file_io.new_input(path).unwrap().read().await.unwrap();
    // The file ends with the payload length, four flag bytes and the magic.
    let trailer = &bytes[bytes.len() - 12..];
    let payload = u32::from_le_bytes(trailer[..4].try_into().unwrap());
    StatisticsFile {
        snapshot_id,
        statistics_path: path.to_string(),
        file_size_in_bytes: bytes.len() as i64,
        file_footer_size_in_bytes: i64::from(payload) + 16,
        key_metadata: None,
        blob_metadata,
    }
}

/// A registration alone, for lookups that must not open the file.
pub(crate) fn registration(snapshot_id: i64, columns: &[(i32, Option<&str>)]) -> StatisticsFile {
    StatisticsFile {
        snapshot_id,
        statistics_path: "file:///never-opened.puffin".into(),
        file_size_in_bytes: 1,
        file_footer_size_in_bytes: 1,
        key_metadata: None,
        blob_metadata: columns
            .iter()
            .map(|(field, ndv)| registered_blob(snapshot_id, *field, *ndv))
            .collect(),
    }
}

/// One registered sketch, for adding a column to a file's registration.
pub(crate) fn registered_blob(snapshot_id: i64, field: i32, ndv: Option<&str>) -> BlobMetadata {
    BlobMetadata {
        r#type: APACHE_DATASKETCHES_THETA_V1.into(),
        snapshot_id,
        sequence_number: snapshot_id,
        fields: vec![field],
        properties: ndv
            .map(|ndv| (NDV_PROPERTY.to_string(), ndv.to_string()))
            .into_iter()
            .collect(),
    }
}

/// Files opened for reading while a future ran.
pub(crate) struct FileOpens(Vec<TestStorageRequest>);

impl FileOpens {
    pub(crate) fn of(&self, path: &str) -> usize {
        self.0
            .iter()
            .filter(|request| request.operation == "read" && request.path == path)
            .count()
    }
}

/// Runs a future and reports the files it opened through [`local_file_io`] or
/// any other storage of this crate.
pub(crate) async fn observing_opens<F: Future>(future: F) -> (F::Output, FileOpens) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let output = TEST_STORAGE_REQUESTS.scope(requests.clone(), future).await;
    let opened = requests.lock().unwrap().clone();
    (output, FileOpens(opened))
}
