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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0414."
)]

//! The awaited Parquet reader against the blocking one: the same rows,
//! positions and storage reads, with a decoder request's independent ranges
//! fetched concurrently through the source's range service.

use std::collections::HashMap;
use std::fs::File;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::{Fixture, between, collect};
use arrow::array::{ArrayRef, Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_connector_types::{ConnectorValue, StorageAccessDomainId};
use novarocks_fs::{
    AsyncFileBatchReader, BoundFile, CacheOptions, DataCachePolicy, FileBatch, FileCancellation,
    FileErrorKind, FileFormat, FileIdentity, FileIoFuture, FileIoJob, FileIoRuntime, FileIoSpawner,
    FileProjection, FileRangeScope, FileRangeService, FileReadContext, FileReadRange,
    FileReadRequest, FileReaderOptions, FileResult, FsAccessResolver, ReaderSizing,
    TokioFileIoRuntime, inspect_parquet_metadata, inspect_parquet_metadata_async, open_file_reader,
    open_file_reader_async,
};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tokio::sync::Notify;

/// Spawns each file task on the runtime but holds it until the test
/// releases its spawn index. A failed task is dropped unrun on release.
struct OrderedGateSpawner {
    handle: tokio::runtime::Handle,
    started: AtomicUsize,
    gates: Mutex<HashMap<usize, Arc<Notify>>>,
    released: Mutex<Vec<usize>>,
    fail: Mutex<Vec<usize>>,
    hold: bool,
}

impl OrderedGateSpawner {
    fn new(handle: tokio::runtime::Handle, hold: bool) -> Arc<Self> {
        Arc::new(Self {
            handle,
            started: AtomicUsize::new(0),
            gates: Mutex::new(HashMap::new()),
            released: Mutex::new(Vec::new()),
            fail: Mutex::new(Vec::new()),
            hold,
        })
    }

    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    fn gate(&self, index: usize) -> Arc<Notify> {
        Arc::clone(
            self.gates
                .lock()
                .unwrap()
                .entry(index)
                .or_insert_with(|| Arc::new(Notify::new())),
        )
    }

    fn release(&self, index: usize) {
        self.released.lock().unwrap().push(index);
        self.gate(index).notify_one();
    }

    async fn wait_for_pair(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while self.started() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("both column chunks are in flight together");
    }

    fn fail_unrun(&self, index: usize) {
        self.fail.lock().unwrap().push(index);
    }
}

impl FileIoSpawner for OrderedGateSpawner {
    fn spawn(&self, task: FileIoFuture) -> FileResult<FileIoJob> {
        let index = self.started.fetch_add(1, Ordering::SeqCst);
        let fail = self.fail.lock().unwrap().contains(&index);
        let hold = self.hold && !self.released.lock().unwrap().contains(&index);
        let gate = self.gate(index);
        Ok(FileIoJob::new(self.handle.spawn(async move {
            if hold {
                gate.notified().await;
            }
            if fail {
                drop(task);
                return;
            }
            task.await;
        })))
    }
}

/// Counts file tasks, one per storage read segment or stat.
struct CountingSpawner {
    handle: tokio::runtime::Handle,
    spawned: AtomicUsize,
}

impl FileIoSpawner for CountingSpawner {
    fn spawn(&self, task: FileIoFuture) -> FileResult<FileIoJob> {
        self.spawned.fetch_add(1, Ordering::SeqCst);
        Ok(FileIoJob::new(self.handle.spawn(task)))
    }
}

struct LargeFile {
    _directory: tempfile::TempDir,
    file: BoundFile,
    runtime: tokio::runtime::Runtime,
}

/// Three row groups of 20 000 rows: well past the small-file probe, so
/// every read reaches storage by exact range.
fn large_parquet() -> LargeFile {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("large.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(20_000))
        .set_data_page_row_count_limit(5_000)
        .set_write_batch_size(5_000)
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create(&path).expect("create Parquet"),
        Arc::clone(&schema),
        Some(properties),
    )
    .expect("Parquet writer");
    for group in 0..3 {
        let start = group * 20_000;
        let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(start..start + 20_000));
        let names: ArrayRef = Arc::new(StringArray::from(
            (start..start + 20_000)
                .map(|value| format!("name-{value:08}"))
                .collect::<Vec<_>>(),
        ));
        writer
            .write(&RecordBatch::try_new(Arc::clone(&schema), vec![ids, names]).expect("batch"))
            .expect("write row group");
    }
    writer.close().expect("close Parquet");
    let file_size = std::fs::metadata(&path).expect("metadata").len();
    assert!(file_size > novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES);
    let access = FsAccessResolver::new()
        .resolve_location(
            StorageAccessDomainId::from_bytes([2; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("resolve");
    let file = access
        .bind(
            0,
            FileIdentity::new(path.to_string_lossy(), file_size, None),
        )
        .expect("bind");
    LargeFile {
        _directory: directory,
        file,
        runtime: tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime"),
    }
}

fn with_range_cache(file: &BoundFile) -> BoundFile {
    FsAccessResolver::new()
        .with_file_cache(crate::common::file_cache(1 << 20))
        .resolve_location(file.access_domain(), file.identity().path(), None)
        .expect("resolve cached fixture")
        .bind(
            0,
            file.identity()
                .clone()
                .with_generation(novarocks_fs::FileGeneration::immutable([1; 16], 41)),
        )
        .expect("bind cached fixture")
}

fn cache_policy(read: bool, populate: bool) -> DataCachePolicy {
    DataCachePolicy::external(CacheOptions {
        enable_scan_datacache: read,
        enable_populate_datacache: populate,
        enable_datacache_async_populate_mode: false,
        enable_datacache_io_adaptor: false,
        enable_cache_select: false,
        datacache_evict_probability: 100,
        datacache_priority: 0,
        datacache_ttl_seconds: 0,
        datacache_sharing_work_period: None,
    })
}

fn request_through(
    file: &BoundFile,
    handle: &tokio::runtime::Handle,
    spawner: Arc<dyn FileIoSpawner>,
    service: Option<Arc<FileRangeService>>,
) -> FileReadRequest {
    FileReadRequest {
        file: file.clone(),
        format: FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        range: FileReadRange::WholeFile,
        projection: FileProjection::All,
        sizing: ReaderSizing {
            max_read_rows: NonZeroUsize::new(4096).unwrap(),
            max_read_bytes: 64 * 1024 * 1024,
        },
        predicates: Arc::new([]),
        row_groups: None,
        options: FileReaderOptions::default(),
        cache: None,
        prepared_input: None,
        context: FileReadContext {
            turn: None,
            cancellation: FileCancellation::new(),
            deadline: None,
            runtime: Arc::new(TokioFileIoRuntime::new(handle.clone())) as Arc<dyn FileIoRuntime>,
            io_spawner: spawner,
            range: service.map(|service| {
                service.bind(
                    FileRangeScope::for_test(1, 0, 1, 1, 0, 1).unwrap(),
                    Default::default(),
                    Default::default(),
                )
            }),
        },
    }
}

fn service(spawner: Arc<dyn FileIoSpawner>, window: usize) -> Arc<FileRangeService> {
    FileRangeService::new(
        NonZeroUsize::new(window).unwrap(),
        NonZeroUsize::new(window).unwrap(),
        NonZeroUsize::new(16).unwrap(),
        spawner,
    )
}

/// The condition holds for a part of the second row group only, so its page
/// indexes are worth loading.
fn select_first_page_of_second_group(request: &mut FileReadRequest) {
    request.options.enable_parquet_reader_page_index = true;
    request.predicates = [between(
        0,
        Some(ConnectorValue::Integer(20_000)),
        Some(ConnectorValue::Integer(24_999)),
    )]
    .into();
}

async fn collect_awaited(reader: &mut AsyncFileBatchReader) -> FileResult<Vec<FileBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = reader.next_batch().await? {
        batches.push(batch);
    }
    Ok(batches)
}

fn rows(batches: &[FileBatch]) -> Vec<(i32, String, u64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column");
        let names = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column");
        let positions = batch.physical_row_positions.as_ref().expect("positions");
        for row in 0..batch.batch.num_rows() {
            rows.push((
                ids.value(row),
                names.value(row).to_string(),
                positions.value(row),
            ));
        }
    }
    rows
}

#[test]
fn awaited_reader_matches_the_blocking_reader_row_for_row() {
    // Page selection and a predicate over the small fixture.
    let fixture = Fixture::parquet();
    let selective = |request: &mut FileReadRequest| {
        request.predicates = [between(0, Some(ConnectorValue::Integer(2)), None)].into();
        request.row_groups = Some(vec![0]);
        request.options.enable_parquet_reader_page_index = true;
    };
    let mut blocking = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        3,
        1 << 20,
    );
    selective(&mut blocking);
    let expected = collect(open_file_reader(blocking).expect("open").as_mut()).expect("read");
    let mut awaited = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        3,
        1 << 20,
    );
    selective(&mut awaited);
    let actual = fixture.io.handle().block_on(async {
        let mut reader = open_file_reader_async(awaited, None).await.expect("open");
        collect_awaited(&mut reader).await.expect("read")
    });
    assert!(!expected.is_empty());
    assert_eq!(rows(&actual), rows(&expected));

    // Every row group of the large file, through the range service.
    let large = large_parquet();
    let handle = large.runtime.handle().clone();
    let spawner: Arc<dyn FileIoSpawner> = Arc::new(CountingSpawner {
        handle: handle.clone(),
        spawned: AtomicUsize::new(0),
    });
    let blocking = request_through(
        &large.file,
        &handle,
        Arc::clone(&spawner),
        Some(service(Arc::clone(&spawner), 2)),
    );
    let expected = collect(open_file_reader(blocking).expect("open").as_mut()).expect("read");
    let awaited = request_through(
        &large.file,
        &handle,
        Arc::clone(&spawner),
        Some(service(Arc::clone(&spawner), 2)),
    );
    let actual = handle.block_on(async {
        let mut reader = open_file_reader_async(awaited, None).await.expect("open");
        collect_awaited(&mut reader).await.expect("read")
    });
    assert_eq!(rows(&expected).len(), 60_000);
    assert_eq!(rows(&actual), rows(&expected));
}

#[test]
fn awaited_footer_and_page_indexes_read_what_the_blocking_path_reads() {
    let large = large_parquet();
    let handle = large.runtime.handle().clone();
    let count_reads = |awaited: bool, page_indexes: bool| {
        let spawner = Arc::new(CountingSpawner {
            handle: handle.clone(),
            spawned: AtomicUsize::new(0),
        });
        let as_spawner: Arc<dyn FileIoSpawner> = spawner.clone();
        let file = with_range_cache(&large.file);
        let mut request = request_through(
            &file,
            &handle,
            Arc::clone(&as_spawner),
            Some(service(as_spawner, 2)),
        );
        let context = request.context.clone();
        let cache = Arc::clone(file.file_cache().unwrap());
        request.cache = Some(cache_policy(true, true));
        if page_indexes {
            select_first_page_of_second_group(&mut request);
        }
        if awaited {
            handle.block_on(async {
                let inspection = inspect_parquet_metadata_async(
                    file,
                    None,
                    context,
                    novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
                )
                .await
                .expect("inspect");
                let footer_reads = spawner.spawned.load(Ordering::SeqCst);
                if page_indexes {
                    let mut reader = open_file_reader_async(request, Some(&inspection))
                        .await
                        .expect("open");
                    assert_eq!(cache.indexed_bytes(), 0);
                    let metrics = reader.metrics_snapshot();
                    assert_eq!((metrics.cache_hits, metrics.cache_misses), (0, 0));
                    assert!(reader.next_batch().await.expect("read").is_some());
                }
                (footer_reads, spawner.spawned.load(Ordering::SeqCst))
            })
        } else {
            let inspection = inspect_parquet_metadata(
                file,
                None,
                context,
                novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
            )
            .expect("inspect");
            let footer_reads = spawner.spawned.load(Ordering::SeqCst);
            if page_indexes {
                let mut reader = novarocks_fs::open_file_reader_with_parquet_inspection(
                    request,
                    Some(&inspection),
                )
                .expect("open");
                assert_eq!(cache.indexed_bytes(), 0);
                let metrics = reader.metrics_snapshot();
                assert_eq!((metrics.cache_hits, metrics.cache_misses), (0, 0));
                assert!(reader.next_batch().expect("read").is_some());
            }
            (footer_reads, spawner.spawned.load(Ordering::SeqCst))
        }
    };
    let (blocking_footer, _) = count_reads(false, false);
    let (awaited_footer, _) = count_reads(true, false);
    assert_eq!(blocking_footer, 2, "the 8-byte tail, then the metadata");
    assert_eq!(awaited_footer, blocking_footer);
    let (_, blocking_indexed) = count_reads(false, true);
    let (_, awaited_indexed) = count_reads(true, true);
    assert_eq!(awaited_indexed, blocking_indexed);
}

#[test]
fn direct_open_keeps_footer_and_page_indexes_out_of_the_shared_cache() {
    let large = large_parquet();
    let file = with_range_cache(&large.file);
    let handle = large.runtime.handle();
    let spawner = Arc::new(CountingSpawner {
        handle: handle.clone(),
        spawned: AtomicUsize::new(0),
    });
    let mut request = request_through(
        &file,
        handle,
        spawner.clone(),
        Some(service(spawner.clone(), 2)),
    );
    request.cache = Some(cache_policy(true, true));
    select_first_page_of_second_group(&mut request);
    let mut blocking = open_file_reader(request.clone()).expect("blocking direct open");
    let cold = blocking.metrics_snapshot();
    assert_eq!((cold.cache_hits, cold.cache_misses), (0, 0));
    assert_eq!(file.file_cache().unwrap().indexed_bytes(), 0);
    let cold_requests = spawner.spawned.load(Ordering::SeqCst);
    assert!(cold_requests > 2, "footer tail, metadata and page indexes");
    blocking.close().expect("close blocking reader");

    handle.block_on(async {
        let mut reader = open_file_reader_async(request, None)
            .await
            .expect("awaited direct open");
        let opened = reader.metrics_snapshot();
        assert_eq!((opened.cache_hits, opened.cache_misses), (0, 0));
        assert_eq!(file.file_cache().unwrap().indexed_bytes(), 0);
        assert_eq!(
            spawner.spawned.load(Ordering::SeqCst) - cold_requests,
            cold_requests
        );
        reader.close().expect("close awaited reader");
    });
}

#[test]
fn a_decoder_request_s_ranges_run_concurrently_and_land_in_order() {
    let large = large_parquet();
    let handle = large.runtime.handle().clone();
    // The footer comes through an ungated path, so the gated spawner sees
    // only the decoder's two column chunks.
    let plain: Arc<dyn FileIoSpawner> = Arc::new(CountingSpawner {
        handle: handle.clone(),
        spawned: AtomicUsize::new(0),
    });
    let inspection = inspect_parquet_metadata(
        large.file.clone(),
        None,
        request_through(&large.file, &handle, plain, None).context,
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect");
    let gated = OrderedGateSpawner::new(handle.clone(), true);
    let as_spawner: Arc<dyn FileIoSpawner> = gated.clone();
    let range_service = service(Arc::clone(&as_spawner), 2);
    let mut request = request_through(
        &large.file,
        &handle,
        Arc::clone(&as_spawner),
        Some(Arc::clone(&range_service)),
    );
    request.row_groups = Some(vec![2]);
    request.options.coalesce_reads = false;

    let reading = handle.spawn(async move {
        let mut reader = open_file_reader_async(request, Some(&inspection))
            .await
            .expect("open");
        collect_awaited(&mut reader).await
    });
    handle.block_on(gated.wait_for_pair());
    // The later chunk completes first; the decoder still gets each chunk
    // at its own range.
    gated.release(1);
    gated.release(0);
    let batches = handle
        .block_on(reading)
        .expect("reading task")
        .expect("read");
    let rows = rows(&batches);
    assert_eq!(rows.len(), 20_000);
    assert_eq!(rows[0], (40_000, "name-00040000".to_string(), 40_000));
    assert_eq!(rows[19_999], (59_999, "name-00059999".to_string(), 59_999));
    handle.block_on(range_service.drain()).expect("I/O drain");
}

#[test]
fn a_failed_range_stops_its_sibling_and_the_error_wins() {
    let large = large_parquet();
    let handle = large.runtime.handle().clone();
    let plain: Arc<dyn FileIoSpawner> = Arc::new(CountingSpawner {
        handle: handle.clone(),
        spawned: AtomicUsize::new(0),
    });
    let inspection = inspect_parquet_metadata(
        large.file.clone(),
        None,
        request_through(&large.file, &handle, plain, None).context,
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect");
    let gated = OrderedGateSpawner::new(handle.clone(), true);
    gated.fail_unrun(0);
    let as_spawner: Arc<dyn FileIoSpawner> = gated.clone();
    let range_service = service(Arc::clone(&as_spawner), 2);
    let mut request = request_through(
        &large.file,
        &handle,
        Arc::clone(&as_spawner),
        Some(Arc::clone(&range_service)),
    );
    request.row_groups = Some(vec![0]);
    request.options.coalesce_reads = false;

    let reading = handle.spawn(async move {
        let mut reader = open_file_reader_async(request, Some(&inspection))
            .await
            .expect("open");
        collect_awaited(&mut reader).await
    });
    // An earlier failure can legitimately prevent the second dispatch.
    // Fail the first range only once there is a sibling to cancel.
    handle.block_on(gated.wait_for_pair());
    gated.release(0);
    let error = handle
        .block_on(reading)
        .expect("reading task")
        .expect_err("a chunk failed");
    assert_eq!(error.kind(), FileErrorKind::Internal);
    assert_eq!(gated.started(), 2, "the sibling had been dispatched");
    // The held sibling was stopped; once its task runs it exits, and the
    // source has nothing left in flight.
    gated.release(1);
    handle.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), range_service.drain())
            .await
            .expect("the stopped sibling exits")
            .expect("I/O drain");
    });
}

#[test]
fn concurrent_ranges_of_a_small_file_share_one_whole_file_read() {
    let fixture = Fixture::parquet();
    let cached = with_range_cache(&fixture.file);
    let handle = fixture.io.handle();
    for (file, read, populate) in [
        (&fixture.file, true, true),
        (&cached, true, true),
        (&cached, true, false),
        (&cached, false, true),
        (&cached, false, false),
    ] {
        let spawner = Arc::new(CountingSpawner {
            handle: handle.clone(),
            spawned: AtomicUsize::new(0),
        });
        let as_spawner: Arc<dyn FileIoSpawner> = spawner.clone();
        let mut request = request_through(
            file,
            &handle,
            Arc::clone(&as_spawner),
            Some(service(as_spawner, 4)),
        );
        request.options.coalesce_reads = false;
        request.cache = Some(cache_policy(read, populate));
        handle.block_on(async {
            let inspection = inspect_parquet_metadata_async(
                file.clone(),
                None,
                request.context.clone(),
                novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
            )
            .await
            .expect("inspect");
            assert_eq!(inspection.storage_bytes_read(), file.identity().file_size());
            let mut reader = open_file_reader_async(request, Some(&inspection))
                .await
                .expect("open");
            let batches = collect_awaited(&mut reader).await.expect("read");
            assert_eq!(
                rows(&batches),
                (0..8)
                    .map(|i| (i, format!("name-{i}"), i as u64))
                    .collect::<Vec<_>>()
            );
            let metrics = reader.metrics_snapshot();
            assert_eq!((metrics.cache_hits, metrics.cache_misses), (0, 0));
            assert_eq!(metrics.read_requests, 0);
            reader.close().expect("close small-file reader");
        });
        assert_eq!(
            spawner.spawned.load(Ordering::SeqCst),
            1,
            "footer and every column chunk come from one whole-file read"
        );
        assert_eq!(cached.file_cache().unwrap().indexed_bytes(), 0);
    }
}

#[test]
fn orc_footer_uses_bound_ranges_and_preserves_permission_errors() {
    use crate::common::orc::{Object, fixture, request};
    use novarocks_fs::read_orc_footer_async;
    let local = fixture("orders");
    for (name, ranges) in [
        ("orders", std::iter::once(0..961).collect()),
        ("large_tail", vec![50127..66511, 527..50127]),
    ] {
        let object = Object::new(name, false);
        let mut req = request(&local);
        req.file = object.file.clone();
        let read = local
            .io
            .handle()
            .block_on(read_orc_footer_async(req))
            .unwrap();
        assert_eq!(read.row_count(), 4);
        assert_eq!(
            read.metrics_snapshot().bytes_read,
            ranges.iter().map(|r| r.len() as u64).sum::<u64>()
        );
        let actual = Arc::clone(&object.requests);
        drop(object);
        assert_eq!(*actual.lock().unwrap(), ranges);
    }
    let object = Object::new("orders", true);
    let mut req = request(&local);
    req.file = object.file.clone();
    let error = local
        .io
        .handle()
        .block_on(read_orc_footer_async(req))
        .err()
        .unwrap();
    assert_eq!(error.kind(), FileErrorKind::Permission);
}

#[test]
fn orc_footer_stops_on_failed_prefix_read_or_cancellation() {
    use crate::common::orc::{fixture, request};
    use novarocks_fs::read_orc_footer_async;
    let file = fixture("large_tail");
    let handle = file.io.handle();
    for cancel in [false, true] {
        let gates = OrderedGateSpawner::new(handle.clone(), true);
        gates.release(0);
        if !cancel {
            gates.fail_unrun(1);
        }
        let mut req = request(&file);
        req.context.io_spawner = gates.clone();
        let stop = req.context.cancellation.clone();
        let reading = handle.spawn(read_orc_footer_async(req));
        handle.block_on(gates.wait_for_pair());
        if cancel {
            stop.cancel();
        }
        gates.release(1);
        let error = handle.block_on(reading).unwrap().err().unwrap();
        assert_eq!(
            error.kind(),
            if cancel {
                FileErrorKind::Cancelled
            } else {
                FileErrorKind::Internal
            }
        );
        assert_eq!(
            handle
                .block_on(read_orc_footer_async(request(&file)))
                .unwrap()
                .row_count(),
            4
        );
    }
}

#[test]
fn orc_stripe_requests_share_the_footer_and_charge_every_returned_byte() {
    use crate::common::orc::{Object, fixture, request};
    use arrow::array::Float64Array;
    use novarocks_fs::{open_orc_footer_read, read_orc_footer_async};
    let local = fixture("orders");
    let handle = local.io.handle();
    for coalesce in [false, true] {
        let object = Object::new("ranges", false);
        let mut req = request(&local);
        req.file = object.file.clone();
        req.sizing.max_read_rows = NonZeroUsize::new(4096).unwrap();
        req.options.coalesce_reads = coalesce;
        req.options.coalesce_max_gap = 1515;
        let footer = handle.block_on(read_orc_footer_async(req)).unwrap();
        let mut reader =
            open_orc_footer_read(footer, FileProjection::RootIndices(vec![4, 2, 0, 0]), true)
                .unwrap();
        let mut row = 0u64;
        while let Some(b) = handle.block_on(reader.next_batch()).unwrap() {
            for (slot, expected) in [5., 3., 1., 1.].into_iter().enumerate() {
                let column = b
                    .batch
                    .column(slot)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert!(column.values().iter().all(|&v| v == expected));
            }
            let positions = b.physical_row_positions.unwrap();
            for &position in positions.values() {
                assert_eq!(position, row);
                row += 1;
            }
        }
        assert_eq!(row, 65536);
        let actual = Arc::clone(&object.requests);
        drop(object);
        let mut expected = vec![2082451..2098835, 2098670..2098743];
        if coalesce {
            expected.push(3..1050094);
        } else {
            expected.extend([3..524291, 525806..1050094]);
        }
        expected.push(1574382..2098670);
        assert_eq!(*actual.lock().unwrap(), expected);
        let m = reader.metrics_snapshot();
        assert_eq!(
            m.bytes_read,
            expected.iter().map(|r| r.len() as u64).sum::<u64>()
        );
        assert_eq!(m.rows_decoded, row);
    }
}

#[test]
fn orc_binary_conflict_fails_before_reading_stripe_streams() {
    use crate::common::orc::{Object, fixture, request};
    let local = fixture("orders");
    let object = Object::new("binary_change", false);
    let mut req = request(&local);
    req.file = object.file.clone();
    req.projection = FileProjection::RootIndices(vec![0]);
    let handle = local.io.handle();
    let mut reader = handle.block_on(open_file_reader_async(req, None)).unwrap();
    let first = handle.block_on(reader.next_batch()).unwrap().unwrap();
    assert_eq!(first.physical_row_positions.unwrap().value(0), 0);
    let error = handle.block_on(reader.next_batch()).unwrap_err();
    assert_eq!(error.kind(), FileErrorKind::Corrupt);
    assert!(error.to_string().contains("DICTIONARY"));
    assert_eq!(reader.metrics_snapshot().batches_delivered, 1);
    let actual = Arc::clone(&object.requests);
    drop(object);
    assert_eq!(
        *actual.lock().unwrap(),
        [63816..80200, 40010..40056, 3..6, 80065..80121]
    );
}

#[test]
fn orc_two_disjoint_groups_use_the_same_window_and_stop_together() {
    use crate::common::orc::fixture;
    use arrow::array::Float64Array;
    let local = fixture("ranges");
    let handle = local.io.handle();
    for fault in [
        None,
        Some(FileErrorKind::Internal),
        Some(FileErrorKind::Cancelled),
    ] {
        let gated = OrderedGateSpawner::new(handle.clone(), true);
        let spawner: Arc<dyn FileIoSpawner> = gated.clone();
        let ranges = service(Arc::clone(&spawner), 2);
        let mut req = request_through(&local.file, &handle, spawner, Some(Arc::clone(&ranges)));
        req.format = FileFormat::Orc;
        req.projection = FileProjection::RootIndices(vec![4, 0]);
        req.options.coalesce_reads = false;
        let stop = req.context.cancellation.clone();
        gated.release(0);
        gated.release(1);
        if fault == Some(FileErrorKind::Internal) {
            gated.fail_unrun(2);
        }
        let reading = handle.spawn(async move {
            let mut reader = open_file_reader_async(req, None).await?;
            reader.next_batch().await
        });
        handle.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while gated.started() < 4 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        });
        if fault == Some(FileErrorKind::Cancelled) {
            stop.cancel();
        }
        if fault.is_none() {
            gated.release(3);
        }
        gated.release(2);
        let result = handle.block_on(reading).unwrap();
        if let Some(kind) = fault {
            gated.release(3);
            assert_eq!(result.unwrap_err().kind(), kind);
        } else {
            let batch = result.unwrap().unwrap();
            for (index, value) in [5., 1.].into_iter().enumerate() {
                let col = batch
                    .batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert_eq!(col.value(0), value);
            }
        }
        handle.block_on(ranges.drain()).unwrap();
    }
}

#[test]
fn orc_zero_columns_and_small_files_do_not_trigger_extra_reads() {
    use crate::common::orc::{Object, fixture, request};
    let local = fixture("orders");
    let handle = local.io.handle();
    for (name, projection, size) in [
        ("orders", FileProjection::All, 961),
        ("ranges", FileProjection::RootNames(vec![]), 16384),
    ] {
        let object = Object::new(name, false);
        let mut req = request(&local);
        req.file = object.file.clone();
        req.projection = projection;
        req.sizing.max_read_rows = NonZeroUsize::new(4096).unwrap();
        let mut reader = handle.block_on(open_file_reader_async(req, None)).unwrap();
        let batches = handle.block_on(collect_awaited(&mut reader)).unwrap();
        let metrics = reader.metrics_snapshot();
        assert_eq!(metrics.bytes_read, size);
        if name == "ranges" {
            assert_eq!(metrics.rows_decoded, 0);
            assert_eq!(
                batches.iter().map(|b| b.batch.num_rows()).sum::<usize>(),
                65536
            );
        }
        let actual = Arc::clone(&object.requests);
        drop(object);
        assert_eq!(actual.lock().unwrap().len(), 1);
    }
}

#[test]
fn orc_exact_range_cache_is_reused_across_independent_reads() {
    let local = crate::common::orc::fixture("ranges");
    let file = with_range_cache(&local.file);
    let handle = local.io.handle();
    for cold in [true, false] {
        use novarocks_connector_api::connector::ConnectorIoBytes;
        let cached = ConnectorIoBytes::default();
        let external = ConnectorIoBytes::default();
        let physical =
            ConnectorIoBytes::default().child_with_read_sources(cached.clone(), external.clone());
        let mut request = crate::common::orc::request(&local);
        request.file = file
            .access()
            .clone()
            .with_physical_read_bytes(Some(&physical))
            .bind(0, file.identity().clone())
            .unwrap();
        request.cache = Some(cache_policy(true, true));
        request.projection = FileProjection::RootIndices(vec![0]);
        let mut reader = handle
            .block_on(open_file_reader_async(request, None))
            .unwrap();
        let first = handle.block_on(reader.next_batch()).unwrap().unwrap();
        assert_eq!(first.physical_row_positions.unwrap().value(1), 1);
        let stats = reader.metrics_snapshot();
        assert_eq!(physical.snapshot(), Some(16384 + 73 + 524288));
        assert_eq!(cached.snapshot(), Some(if cold { 0 } else { 73 + 524288 }));
        assert_eq!(external.snapshot(), Some(stats.bytes_read));
        if cold {
            assert_eq!(stats.cache_hits, 0);
            assert_eq!(stats.bytes_read, 16384 + 73 + 524288);
        } else {
            assert_eq!(stats.cache_hits, 2);
            assert_eq!(stats.bytes_read, 16384);
        }
    }
}

#[test]
fn orc_timestamp_leaves_keep_trino_fractions_nulls_and_wide_dates() {
    use crate::common::orc::{fixture, request, time_rows};
    use arrow::{
        array::{Array, AsArray},
        datatypes::Decimal128Type,
    };
    use novarocks_fs::{open_orc_footer_read, read_orc_footer_async};
    for (name, ids) in [
        ("time_missing", vec![1usize, 2, 3, 4]),
        ("time_utc", vec![4, 1, 2, 1, 3]),
        ("time_local", vec![3, 4]),
    ] {
        let file = fixture(name);
        let handle = file.io.handle();
        let footer = handle
            .block_on(read_orc_footer_async(request(&file)))
            .unwrap();
        for &id in &ids {
            let node = &footer.facts().types[id];
            assert_eq!(node.kind, if id <= 2 { 9 } else { 18 });
            let unit = if matches!(id, 2 | 4) {
                "NANOS"
            } else {
                "MICROS"
            };
            assert!(
                node.attributes
                    .iter()
                    .any(|(k, v)| k.as_deref() == Some("iceberg.timestamp-unit")
                        && v.as_deref() == Some(unit))
            );
        }
        let projection = FileProjection::RootIndices(ids.iter().map(|id| id - 1).collect());
        let mut reader = open_orc_footer_read(footer, projection, true).unwrap();
        let mut row = 0;
        while let Some(batch) = handle.block_on(reader.next_batch()).unwrap() {
            let positions = batch.physical_row_positions.unwrap();
            for i in 0..batch.batch.num_rows() {
                assert_eq!(positions.value(i), row as u64);
                for (slot, &id) in ids.iter().enumerate() {
                    let column = batch.batch.column(slot);
                    assert_eq!(column.data_type(), &DataType::Decimal128(38, 9));
                    let times = column.as_primitive::<Decimal128Type>();
                    let raw = time_rows(id)[row];
                    assert_eq!(
                        times.is_valid(i).then(|| times.value(i)),
                        raw.map(|(_, _, ns)| ns),
                        "{name} type {id} row {row} source {raw:?}"
                    );
                }
                row += 1;
            }
        }
        assert_eq!(row, 8);
    }
}

#[test]
fn orc_timestamp_zone_and_cancellation_fail_without_another_delivery() {
    use crate::common::orc::{fixture, request};
    for (name, kind) in [
        ("time_local", FileErrorKind::Unsupported),
        ("time_empty", FileErrorKind::Unsupported),
        ("time_utc", FileErrorKind::Cancelled),
    ] {
        let file = fixture(name);
        let handle = file.io.handle();
        let req = request(&file);
        let stop = req.context.cancellation.clone();
        let mut reader = handle.block_on(open_file_reader_async(req, None)).unwrap();
        if kind == FileErrorKind::Cancelled {
            handle.block_on(reader.next_batch()).unwrap().unwrap();
            stop.cancel();
        }
        let error = handle.block_on(reader.next_batch()).unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(
            reader.metrics_snapshot().batches_delivered,
            u64::from(kind == FileErrorKind::Cancelled)
        );
        assert!(handle.block_on(reader.next_batch()).unwrap().is_none());
    }
}

#[test]
fn orc_timestamp_in_a_nested_map_preserves_parent_nulls_and_offsets() {
    use crate::common::orc::{fixture, request};
    use arrow::{
        array::{Array, AsArray},
        datatypes::{Date32Type, Decimal128Type},
    };
    let file = fixture("time_nested");
    let handle = file.io.handle();
    let mut reader = handle
        .block_on(open_file_reader_async(request(&file), None))
        .unwrap();
    // Variable widths start at a single row.
    let first = handle.block_on(reader.next_batch()).unwrap().unwrap();
    assert!(first.batch.column(0).as_struct().is_null(0));
    let second = handle.block_on(reader.next_batch()).unwrap().unwrap();
    let lists = second
        .batch
        .column(0)
        .as_struct()
        .column(0)
        .as_list::<i32>();
    assert_eq!(lists.value_offsets(), &[0, 1]);
    let map = lists.values().as_map();
    assert_eq!(map.value_offsets(), &[0, 1]);
    assert_eq!(map.keys().as_primitive::<Date32Type>().value(0), 1);
    assert_eq!(
        map.values().as_primitive::<Decimal128Type>().value(0),
        -1_999_999_000
    );
    assert!(handle.block_on(reader.next_batch()).unwrap().is_none());
}

#[test]
fn orc_day_and_timestamp_require_calendar_evidence_only_before_the_cutover() {
    use crate::common::orc::fixture;
    use arrow::{
        array::AsArray,
        datatypes::{Date32Type, Decimal128Type},
    };
    for name in ["time_unmarked", "time_hybrid", "time_proleptic"] {
        let file = fixture(name);
        let handle = file.io.handle();
        for slot in 0..2 {
            let req = file.request(
                FileFormat::Orc,
                FileProjection::RootIndices(vec![slot]),
                1,
                1024,
            );
            let mut reader = handle.block_on(open_file_reader_async(req, None)).unwrap();
            for day in [-141_427, -141_428] {
                let result = handle.block_on(reader.next_batch());
                if name != "time_proleptic" && day == -141_428 {
                    assert_eq!(result.unwrap_err().kind(), FileErrorKind::Unsupported);
                    break;
                }
                let batch = result.unwrap().unwrap();
                let column = batch.batch.column(0);
                if slot == 0 {
                    assert_eq!(column.as_primitive::<Date32Type>().value(0), day);
                } else {
                    assert_eq!(
                        column.as_primitive::<Decimal128Type>().value(0),
                        i128::from(day) * 86_400_000_000_000
                    );
                }
            }
            assert!(handle.block_on(reader.next_batch()).unwrap().is_none());
        }
    }
}
