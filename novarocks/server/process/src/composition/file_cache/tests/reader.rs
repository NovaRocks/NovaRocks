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

//! Exercise the private resolver and its cache observation across Task-bound
//! reader polls, physical I/O, and replacement of the worker's I/O view.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Array, Int64Array};
use novarocks_connector_api::connector::ConnectorIoBytes;
use novarocks_connector_api::connector::read_stack::{
    ConnectorWorkDelivery, ConnectorWorkObservation,
};
use novarocks_connector_types::ConnectorRangeScope;
use novarocks_fs::{
    CacheOptions, DataCachePolicy, FileFormat, FileProjection, FileRangeScope, FileRangeService,
    FileReadContext, FileReadRange, FileReadRequest, FileReaderOptions,
    ParquetInterpretationPolicy, ReaderSizing, TokioFileIoRuntime, TokioFileIoSpawner,
    inspect_parquet_metadata_async, open_file_reader_async,
};
use novarocks_memory::attribution::future::TaskAttributedFuture;
use sha2::{Digest, Sha256};

use super::*;

const OFFSET: u64 = 4;
const CHUNK: usize = 4505;

// Follow the Worker's scan delivery policy and observe the exact range
// allocation inside its original Task, before any decoding or cache copy.
fn delivery(task: &MemoryTrackingContext, targets: Arc<AtomicUsize>) -> ConnectorWorkDelivery {
    let poll = task.clone();
    let allocate = task.clone();
    ConnectorWorkDelivery::new(
        move |step| {
            if poll.run(step).unwrap() {
                poll.check_limit().unwrap();
            }
            Ok(())
        },
        move |layout, step| {
            allocate
                .run_with_boundaries(|turn| {
                    if step() {
                        if layout.size() == CHUNK {
                            assert_eq!(turn.take_step_growth(), tagged(CHUNK));
                            targets.fetch_add(1, Ordering::Relaxed);
                        }
                        allocate.check_limit().unwrap();
                    }
                })
                .unwrap();
            Ok(())
        },
    )
}

#[derive(Clone, Copy)]
enum Scan {
    NoFill,
    Cold,
    Hot,
}

fn read_id(worker: &WorkerResources, path: &str, id: u64, scan: Scan) -> u64 {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    let fs = worker.filesystem.with_file_io(
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
    );
    let file = bind(&fs, path, 73_651);
    let task = open_task(worker, id);
    let targets = Arc::new(AtomicUsize::new(0));
    let source = ConnectorRangeScope::admitted(1, id as i64, 1, 2, id as i64, 1).unwrap();
    let owner = worker.memory.create_service_observation();
    owner.coverage().unwrap();
    let service = FileRangeService::new(
        NonZeroUsize::MIN,
        NonZeroUsize::MIN,
        NonZeroUsize::MIN,
        fs.file_io_spawner().clone(),
    );
    let context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: None,
        runtime: fs.file_runtime().clone(),
        io_spawner: fs.file_io_spawner().clone(),
        range: Some(service.bind(
            FileRangeScope::from_connector(&source),
            ConnectorWorkObservation::new(move |step| owner.run(step)),
            delivery(&task, targets.clone()),
        )),
    };
    let read = TaskAttributedFuture::try_new(task.clone(), || async move {
        let policy = ParquetInterpretationPolicy::UseArrowHint;
        let inspection =
            inspect_parquet_metadata_async(file.clone(), None, context.clone(), policy)
                .await
                .unwrap();
        let footer = inspection.storage_bytes_read();
        assert!(footer > 0);
        assert_eq!(
            inspection
                .raw_metadata()
                .row_group(0)
                .column(0)
                .byte_range(),
            (OFFSET, CHUNK as u64)
        );
        assert_eq!(targets.load(Ordering::Relaxed), 0);

        // Count physical bytes only after the footer. Without a predicate no
        // index is requested, so only the first id chunk can be read.
        let cached = ConnectorIoBytes::default();
        let external = ConnectorIoBytes::default();
        let physical =
            ConnectorIoBytes::default().child_with_read_sources(cached.clone(), external.clone());
        let request = FileReadRequest {
            file: file
                .access()
                .clone()
                .with_physical_read_bytes(Some(&physical))
                .bind(0, file.identity().clone())
                .unwrap(),
            format: FileFormat::Parquet(policy),
            range: FileReadRange::WholeFile,
            projection: FileProjection::RootNames(vec!["id".into()]),
            sizing: ReaderSizing {
                max_read_rows: NonZeroUsize::new(1024).unwrap(),
                max_read_bytes: 1 << 20,
            },
            predicates: Arc::default(),
            row_groups: Some(vec![0]),
            options: FileReaderOptions {
                coalesce_reads: false,
                ..Default::default()
            },
            cache: Some(DataCachePolicy::external(CacheOptions {
                enable_scan_datacache: true,
                enable_populate_datacache: !matches!(scan, Scan::NoFill),
                enable_datacache_async_populate_mode: false,
                enable_datacache_io_adaptor: false,
                enable_cache_select: false,
                datacache_evict_probability: 100,
                datacache_priority: 0,
                datacache_ttl_seconds: 0,
                datacache_sharing_work_period: None,
            })),
            prepared_input: None,
            context,
        };
        let mut reader = open_file_reader_async(request, Some(&inspection))
            .await
            .unwrap();
        let mut rows = 0i64;
        let mut sum = 0i64;
        while let Some(batch) = reader.next_batch().await.unwrap() {
            assert_eq!(batch.batch.num_columns(), 1);
            let ids = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.null_count(), 0);
            for &value in ids.values().iter() {
                assert_eq!(value, rows);
                rows += 1;
                sum += value;
            }
        }
        assert_eq!((rows, sum), (1024, 523_776));
        let metrics = reader.metrics_snapshot();
        let hit = matches!(scan, Scan::Hot);
        let requests = u64::from(!hit);
        assert_eq!(
            (metrics.cache_hits, metrics.cache_misses),
            (u64::from(hit), requests)
        );
        assert_eq!(metrics.read_requests, requests);
        assert_eq!(metrics.bytes_read, requests * CHUNK as u64);
        assert_eq!(physical.snapshot(), Some(CHUNK as u64));
        assert_eq!(cached.snapshot(), Some(u64::from(hit) * CHUNK as u64));
        assert_eq!(external.snapshot(), Some(metrics.bytes_read));
        assert_eq!(targets.load(Ordering::Relaxed), requests as usize);
        reader.close().unwrap();
        footer
    })
    .unwrap();
    let footer = runtime.block_on(read).unwrap();
    service.close_admission();
    runtime.block_on(service.drain()).unwrap();
    task.check_limit().unwrap();
    footer
}

#[test]
fn async_parquet_fill_survives_task_exit_and_hits_only_on_the_same_worker() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../novarocks/storage/fs/tests/data/writer-corpus/pyarrow");
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("pyarrow-manifest.json")).unwrap())
            .unwrap();
    let path = root.join("pyarrow-23.0.1.parquet").canonicalize().unwrap();
    let path = path.to_str().unwrap();
    let bytes = std::fs::read(path).unwrap();
    assert_eq!(bytes.len(), 73_651);
    assert_eq!(
        format!("{:x}", Sha256::digest(&bytes)),
        manifest["sha256"].as_str().unwrap()
    );

    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    let first = worker(runtime.handle());
    let second = worker(runtime.handle());
    let empty = sample(&first);
    let control_footer = read_id(&first, path, 1, Scan::NoFill);
    assert_eq!(sample(&first), empty);

    let baseline = first.memory.pool_snapshot();
    let cold_footer = read_id(&first, path, 2, Scan::Cold);
    assert_eq!(cold_footer, control_footer);
    assert_eq!(first.memory.pool_snapshot(), baseline);
    let cold = sample(&first);
    assert!(cold.0 >= empty.0 + CHUNK as u64);
    assert!(cold.1 >= empty.1 + tagged(CHUNK));
    let file = bind(&first.filesystem, path, bytes.len());
    let cached = file
        .file_cache()
        .unwrap()
        .lookup(&file, OFFSET, CHUNK)
        .unwrap();
    assert_eq!(
        cached.as_ref(),
        &bytes[OFFSET as usize..OFFSET as usize + CHUNK]
    );
    drop(cached);

    let hot_footer = read_id(&first, path, 3, Scan::Hot);
    assert_eq!(hot_footer, control_footer);
    assert_eq!(first.memory.pool_snapshot(), baseline);
    assert_eq!(sample(&first), cold);

    let other_pool = second.memory.pool_snapshot();
    let other_cache = sample(&second);
    assert_eq!(read_id(&second, path, 4, Scan::NoFill), control_footer);
    assert_eq!(second.memory.pool_snapshot(), other_pool);
    assert_eq!(sample(&second), other_cache);
    assert_eq!(sample(&first), cold);
}
