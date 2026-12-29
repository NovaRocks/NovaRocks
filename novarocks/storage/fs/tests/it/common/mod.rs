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

#![allow(dead_code)]

pub mod orc;
pub mod receipts;
pub mod statistics_file;

use std::fs::File;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{ArrayRef, Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_connector_types::{
    Bound, ConnectorValue, Domain, Range, StorageAccessDomainId, ValueSet,
};
use novarocks_fs::{
    BoundFile, FileBatch, FileBatchReader, FileBytesFuture, FileCache, FileCacheScope,
    FileCancellation, FileFormat, FileIdentity, FileIoFuture, FileIoJob, FileIoRuntime,
    FileIoSpawner, FileProjection, FileReadContext, FileReadRange, FileReadRequest, FileResult,
    FileU64Future, FsAccessResolver, ParquetLeafPredicate, ReaderSizing,
};
use parquet::arrow::ArrowWriter;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;

pub struct TestIo {
    runtime: tokio::runtime::Runtime,
    block_on_bytes_calls: AtomicUsize,
}

impl TestIo {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("test runtime"),
            block_on_bytes_calls: AtomicUsize::new(0),
        })
    }

    pub fn block_on_bytes_calls(&self) -> usize {
        self.block_on_bytes_calls.load(Ordering::Relaxed)
    }

    pub fn handle(&self) -> tokio::runtime::Handle {
        self.runtime.handle().clone()
    }
}

impl FileIoRuntime for TestIo {
    fn block_on_bytes(&self, future: FileBytesFuture) -> FileResult<bytes::Bytes> {
        self.block_on_bytes_calls.fetch_add(1, Ordering::Relaxed);
        self.runtime.block_on(future)
    }

    fn block_on_u64(&self, future: FileU64Future) -> FileResult<u64> {
        self.runtime.block_on(future)
    }
}

impl FileIoSpawner for TestIo {
    #[expect(
        clippy::disallowed_methods,
        reason = "Integration-test I/O carrier owns its original FileIoJob; see ADR-0414."
    )]
    fn spawn(&self, task: FileIoFuture) -> FileResult<FileIoJob> {
        Ok(FileIoJob::new(self.runtime.spawn(task)))
    }
}

pub fn file_cache(capacity: u64) -> Arc<FileCache> {
    struct InlineScope;
    impl FileCacheScope for InlineScope {
        fn run(&self, step: &mut dyn FnMut()) {
            step();
        }
    }
    FileCache::new(
        NonZeroU64::new(capacity).expect("positive capacity"),
        Arc::new(InlineScope),
    )
}

pub struct Fixture {
    pub directory: TempDir,
    pub file: BoundFile,
    pub io: Arc<TestIo>,
}

impl Fixture {
    pub fn parquet() -> Self {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("sample.parquet");
        write_parquet(&path);
        Self::from_path(directory, path)
    }

    pub fn parquet_three_groups() -> Self {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("three-groups.parquet");
        write_parquet_groups(&path, 3);
        Self::from_path(directory, path)
    }

    pub(super) fn from_path(directory: TempDir, path: std::path::PathBuf) -> Self {
        Self::from_path_with_resolver(directory, path, &FsAccessResolver::new())
    }

    pub(super) fn from_path_with_resolver(
        directory: TempDir,
        path: std::path::PathBuf,
        resolver: &FsAccessResolver,
    ) -> Self {
        let file_size = std::fs::metadata(&path).expect("file metadata").len();
        let access = resolver
            .resolve_location(
                StorageAccessDomainId::from_bytes([1; 32]),
                path.to_string_lossy(),
                None,
            )
            .expect("resolve fixture");
        let file = access
            .bind(
                0,
                FileIdentity::new(path.to_string_lossy(), file_size, Some(7)),
            )
            .expect("bind fixture");
        Self {
            directory,
            file,
            io: TestIo::new(),
        }
    }

    pub fn request(
        &self,
        format: FileFormat,
        projection: FileProjection,
        max_rows: usize,
        max_bytes: u64,
    ) -> FileReadRequest {
        let runtime: Arc<dyn FileIoRuntime> = self.io.clone();
        let io_spawner: Arc<dyn FileIoSpawner> = self.io.clone();
        FileReadRequest {
            file: self.file.clone(),
            format,
            range: FileReadRange::WholeFile,
            projection,
            sizing: ReaderSizing {
                max_read_rows: NonZeroUsize::new(max_rows).expect("positive rows"),
                max_read_bytes: max_bytes,
            },
            predicates: Arc::new([]),
            row_groups: None,
            options: Default::default(),
            cache: None,
            prepared_input: None,
            context: FileReadContext {
                turn: None,
                cancellation: FileCancellation::new(),
                deadline: None,
                runtime,
                io_spawner,
                range: None,
            },
        }
    }
}

/// The rows of `leaf` between two inclusive ends, NULL excluded.
pub fn between(
    leaf: usize,
    low: Option<ConnectorValue>,
    high: Option<ConnectorValue>,
) -> ParquetLeafPredicate {
    let end = |value: Option<ConnectorValue>| value.map_or(Bound::Unbounded, Bound::Inclusive);
    segments(leaf, [(end(low), end(high))], false)
}

/// The rows of `leaf` in any of `ends`, and its NULLs when asked for.
pub fn segments(
    leaf: usize,
    ends: impl IntoIterator<Item = (Bound, Bound)>,
    null_allowed: bool,
) -> ParquetLeafPredicate {
    let ends = ends.into_iter().collect::<Vec<_>>();
    let value_type = ends
        .iter()
        .flat_map(|(low, high)| [low.value(), high.value()])
        .flatten()
        .next()
        .expect("a segment with at least one end")
        .value_type();
    let ranges = ends
        .into_iter()
        .map(|(low, high)| Range::try_new(value_type, low, high).expect("segment"))
        .collect();
    ParquetLeafPredicate::new(
        leaf,
        Domain::new(
            ValueSet::of_ranges(value_type, ranges).expect("segments"),
            null_allowed,
        ),
    )
}

pub fn collect(reader: &mut dyn FileBatchReader) -> FileResult<Vec<FileBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = reader.next_batch()? {
        batches.push(batch);
    }
    Ok(batches)
}

fn write_parquet(path: &std::path::Path) {
    write_parquet_groups(path, 2);
}

fn write_parquet_groups(path: &std::path::Path, groups: usize) {
    let schema = fixture_schema();
    let file = File::create(path).expect("create Parquet");
    let properties = WriterProperties::builder()
        .set_data_page_row_count_limit(2)
        .set_write_batch_size(2)
        .build();
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties)).expect("Parquet writer");
    for group in 0..groups {
        writer
            .write(&fixture_batch(&schema, (group * 4) as i32))
            .expect("write row group");
        if group + 1 < groups {
            writer.flush().expect("flush row group");
        }
    }
    writer.close().expect("close Parquet");
}

fn fixture_schema() -> Arc<Schema> {
    let id = Field::new("id", DataType::Int32, false).with_metadata(
        [(PARQUET_FIELD_ID_META_KEY.to_string(), "10".to_string())]
            .into_iter()
            .collect::<std::collections::HashMap<String, String>>(),
    );
    let name = Field::new("name", DataType::Utf8, false).with_metadata(
        [(PARQUET_FIELD_ID_META_KEY.to_string(), "20".to_string())]
            .into_iter()
            .collect::<std::collections::HashMap<String, String>>(),
    );
    Arc::new(Schema::new(vec![id, name]))
}

fn fixture_batch(schema: &Arc<Schema>, start: i32) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(start..start + 4));
    let names: ArrayRef = Arc::new(StringArray::from(
        (start..start + 4)
            .map(|value| format!("name-{value}"))
            .collect::<Vec<_>>(),
    ));
    RecordBatch::try_new(Arc::clone(schema), vec![ids, names]).expect("fixture batch")
}
