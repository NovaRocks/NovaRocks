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

//! Observe the decoder's internal range grouping, backing reuse and in-flight reads.

use super::super::chunk_reader::ReaderMetrics;
use super::*;
use crate::range_service::GateSpawner;
use crate::{
    CacheOptions, DataCachePolicy, FileCache, FileCacheScope, FileCancellation, FileIdentity,
    FileIoRuntime, FileIoSpawner, FileRangeScope, FileRangeService, FileReadContext,
    FsAccessResolver, PreparedFileInput, TokioFileIoRuntime, TokioFileIoSpawner,
};
use bytes::BytesMut;
use novarocks_connector_api::connector::ConnectorIoBytes;
use novarocks_connector_types::StorageAccessDomainId;
use std::num::NonZeroU64;
use std::sync::Arc;
use tokio::runtime::Handle;

fn range_cache() -> (Arc<FileCache>, DataCachePolicy) {
    struct InlineScope;
    impl FileCacheScope for InlineScope {
        fn run(&self, step: &mut dyn FnMut()) {
            step();
        }
    }
    let cache = FileCache::new(NonZeroU64::new(4096).unwrap(), Arc::new(InlineScope));
    let policy = DataCachePolicy::external(CacheOptions {
        enable_scan_datacache: true,
        enable_populate_datacache: true,
        enable_datacache_async_populate_mode: false,
        enable_datacache_io_adaptor: false,
        enable_cache_select: false,
        datacache_evict_probability: 100,
        datacache_priority: 0,
        datacache_ttl_seconds: 0,
        datacache_sharing_work_period: None,
    });
    (cache, policy)
}

#[test]
fn merges_nearby_ranges_within_limit_and_preserves_membership() {
    let ranges = vec![40..50, 0..10, 12..20, 100..110];
    let groups = coalesce_ranges(
        &ranges,
        110,
        FileReaderOptions {
            coalesce_max_bytes: 32,
            coalesce_max_gap: 4,
            ..Default::default()
        },
    )
    .expect("coalesce valid ranges");
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].range, 0..20);
    assert_eq!(groups[0].requests, vec![1, 2]);
    assert_eq!(groups[1].range, 40..50);
    assert_eq!(groups[2].range, 100..110);
}

#[test]
fn disabled_coalescing_keeps_exact_ranges() {
    let ranges = vec![0..10, 10..20];
    let groups = coalesce_ranges(
        &ranges,
        20,
        FileReaderOptions {
            coalesce_reads: false,
            ..Default::default()
        },
    )
    .expect("valid ranges");
    assert_eq!(groups.len(), 2);
}

#[test]
fn contained_request_reuses_a_large_existing_backing() {
    let ranges = vec![0..32, 8..16, 0..32];
    let groups = coalesce_ranges(
        &ranges,
        32,
        FileReaderOptions {
            coalesce_max_bytes: 16,
            coalesce_max_gap: 0,
            ..Default::default()
        },
    )
    .expect("contained input ranges");
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].range, 0..32);
    assert_eq!(groups[0].requests, vec![0, 2, 1]);
}

#[test]
fn duplicate_overlap_and_out_of_order_requests_keep_exact_membership() {
    let ranges = vec![14..20, 0..10, 5..15, 0..10];
    let groups = coalesce_ranges(&ranges, 20, FileReaderOptions::default())
        .expect("valid overlapping ranges");
    assert_eq!(
        groups,
        vec![CoalescedRange {
            range: 0..20,
            requests: vec![1, 3, 2, 0],
        }]
    );
}

#[test]
fn merged_backing_returns_exact_bytes_in_original_request_order() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("ranges.bin");
    std::fs::write(&path, b"abcdefghijklmnopqrst").expect("write fixture");
    let (cache, policy) = range_cache();
    let physical = ConnectorIoBytes::default();
    let access = FsAccessResolver::new()
        .with_file_cache(cache.clone())
        .resolve_location(
            StorageAccessDomainId::from_bytes([17; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("local access")
        .with_physical_read_bytes(Some(&physical));
    let file = access
        .bind(
            0,
            FileIdentity::new(path.to_string_lossy(), 20, None)
                .with_generation(crate::FileGeneration::immutable([1; 16], 41)),
        )
        .expect("bound fixture");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("test runtime");
    let handle = runtime.handle().clone();
    let context = FileReadContext {
        turn: None,
        cancellation: FileCancellation::new(),
        deadline: None,
        runtime: Arc::new(TokioFileIoRuntime::new(handle.clone())) as Arc<dyn FileIoRuntime>,
        io_spawner: Arc::new(TokioFileIoSpawner::new(handle)) as Arc<dyn FileIoSpawner>,
        range: None,
    };
    let metrics = Arc::new(ReaderMetrics::default());
    let reader = BoundChunkReader::new(file, context, Some(policy), Arc::clone(&metrics));
    assert_eq!(reader.range_concurrency().get(), 1);
    let ranges = vec![14..20, 0..10, 5..15, 0..10];
    let bytes = read_decoder_ranges(&reader, &ranges, FileReaderOptions::default())
        .expect("read merged input");
    assert_eq!(
        bytes.iter().map(Bytes::as_ref).collect::<Vec<_>>(),
        vec![
            &b"opqrst"[..],
            &b"abcdefghij"[..],
            &b"fghijklmno"[..],
            &b"abcdefghij"[..]
        ]
    );
    let awaited = runtime
        .block_on(read_decoder_ranges_async(
            &reader,
            &ranges,
            FileReaderOptions::default(),
        ))
        .unwrap();
    assert_eq!(awaited, bytes);
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.read_requests, 2);
    assert_eq!(snapshot.bytes_read, 40);
    assert_eq!((snapshot.cache_hits, snapshot.cache_misses), (0, 2));
    assert_eq!(cache.indexed_bytes(), 0);

    // An uncached footer probe installs the shared scan-local buffer.
    let footer = reader.without_cache();
    assert_eq!(footer.read_bytes(16, 4).unwrap(), b"qrst"[..]);
    std::fs::remove_file(path).unwrap();
    assert_eq!(reader.read_bytes(5, 4).unwrap(), b"fghi"[..]);
    assert_eq!(
        runtime.block_on(reader.read_bytes_async(0, 3)).unwrap(),
        b"abc"[..]
    );
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.read_requests, 3);
    assert_eq!(snapshot.bytes_read, 60);
    assert_eq!(physical.snapshot(), Some(60));
    assert_eq!((snapshot.cache_hits, snapshot.cache_misses), (0, 2));
    assert_eq!(cache.indexed_bytes(), 0);
}

#[test]
// The inverted range is the input under test, not an iteration.
#[allow(clippy::reversed_empty_ranges)]
fn rejects_empty_inverted_and_out_of_file_ranges() {
    for range in [0..0, 10..9, 9..11, u64::MAX - 1..u64::MAX] {
        assert_eq!(
            coalesce_ranges(&[range], 10, FileReaderOptions::default())
                .expect_err("invalid range")
                .kind(),
            FileErrorKind::Corrupt
        );
    }
}

#[test]
fn prepared_full_hit_needs_no_file_read_and_preserves_backing_capacity() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("prepared.bin");
    std::fs::write(&path, b"abcdefghijkl").expect("fixture");
    let task_bytes = novarocks_connector_api::connector::ConnectorIoBytes::default();
    let scan_bytes = task_bytes.child();
    let (cache, policy) = range_cache();
    let access = FsAccessResolver::new()
        .with_file_cache(cache.clone())
        .resolve_location(
            StorageAccessDomainId::from_bytes([17; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("access")
        .with_physical_read_bytes(Some(&scan_bytes));
    let file = access
        .bind(
            0,
            FileIdentity::new(path.to_string_lossy(), 12, None)
                .with_generation(crate::FileGeneration::immutable([1; 16], 41)),
        )
        .expect("bound file");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let handle = runtime.handle().clone();
    let spawner = Arc::new(TokioFileIoSpawner::new(handle.clone()));
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let mut backing = BytesMut::with_capacity(64);
    backing.extend_from_slice(b"abcdefghijkl");
    let prepared = PreparedFileInput::new(&file, 0, backing).expect("prepared input");
    assert_eq!(prepared.retained_backing_capacity(), 64);
    let metrics = Arc::new(ReaderMetrics::default());
    let reader = BoundChunkReader::new(
        file,
        FileReadContext {
            turn: None,
            cancellation: FileCancellation::new(),
            deadline: None,
            runtime: Arc::new(TokioFileIoRuntime::new(handle.clone())),
            io_spawner: spawner,
            range: Some(service.bind(
                FileRangeScope::for_test(1, 0, 1, 1, 0, 1).unwrap(),
                Default::default(),
                Default::default(),
            )),
        },
        Some(policy),
        Arc::clone(&metrics),
    )
    .with_prepared_input(Some(prepared))
    .expect("same file");
    std::fs::remove_file(path).expect("remove source to prove no GET");
    assert_eq!(
        reader.read_bytes(3, 5).expect("covered bytes"),
        b"defgh"[..]
    );
    assert_eq!(
        reader.without_cache().read_bytes(3, 5).unwrap(),
        b"defgh"[..]
    );
    assert_eq!(metrics.snapshot().cache_hits, 0);
    assert_eq!(metrics.snapshot().cache_misses, 0);
    assert_eq!(cache.indexed_bytes(), 0);
    assert_eq!(metrics.snapshot().read_requests, 0);
    assert_eq!(metrics.snapshot().bytes_read, 0);
    assert_eq!(scan_bytes.snapshot(), Some(0));
    assert_eq!(task_bytes.snapshot(), Some(0));
}

#[test]
fn prepared_partial_hit_fills_only_missing_spans() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("prepared.bin");
    std::fs::write(&path, b"abcdefghijkl").expect("fixture");
    let task_bytes = novarocks_connector_api::connector::ConnectorIoBytes::default();
    let external = ConnectorIoBytes::default();
    let cached = ConnectorIoBytes::default();
    let scan_bytes = task_bytes.child_with_read_sources(cached.clone(), external.clone());
    let (cache, policy) = range_cache();
    let access = FsAccessResolver::new()
        .with_file_cache(cache.clone())
        .resolve_location(
            StorageAccessDomainId::from_bytes([17; 32]),
            path.to_string_lossy(),
            None,
        )
        .expect("access")
        .with_physical_read_bytes(Some(&scan_bytes));
    let file = access
        .bind(
            0,
            FileIdentity::new(path.to_string_lossy(), 12, None)
                .with_generation(crate::FileGeneration::immutable([1; 16], 41)),
        )
        .expect("bound file");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let handle = runtime.handle().clone();
    let spawner = Arc::new(TokioFileIoSpawner::new(handle.clone()));
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        spawner.clone(),
    );
    let metrics = Arc::new(ReaderMetrics::default());
    let cancellation = FileCancellation::new();
    let mut prepared = BytesMut::zeroed(4);
    runtime
        .block_on(file.read_into(
            crate::FileReadRange::Bounded {
                offset: 4,
                length: 4,
            },
            &mut prepared,
            &cancellation,
        ))
        .expect("physical preparation read");
    assert_eq!(task_bytes.snapshot(), Some(4));
    let reader = BoundChunkReader::new(
        file.clone(),
        FileReadContext {
            turn: None,
            cancellation: FileCancellation::new(),
            deadline: None,
            runtime: Arc::new(TokioFileIoRuntime::new(handle.clone())),
            io_spawner: spawner,
            range: Some(service.bind(
                FileRangeScope::for_test(1, 0, 1, 1, 0, 1).unwrap(),
                Default::default(),
                Default::default(),
            )),
        },
        Some(policy),
        Arc::clone(&metrics),
    )
    .with_prepared_input(Some(
        PreparedFileInput::new(&file, 4, prepared).expect("prepared input"),
    ))
    .expect("same file");
    assert_eq!(
        reader.read_bytes(0, 12).expect("filled input"),
        b"abcdefghijkl"[..]
    );
    let snapshot = metrics.snapshot();
    assert_eq!((snapshot.cache_hits, snapshot.cache_misses), (0, 1));
    assert_eq!(snapshot.read_requests, 1);
    assert!(cache.indexed_bytes() >= 12);
    assert_eq!(task_bytes.snapshot(), Some(12));
    assert_eq!(external.snapshot(), Some(12));
    assert_eq!(cached.snapshot(), Some(0));
    let hot = runtime.block_on(reader.read_bytes_async(0, 12)).unwrap();
    assert_eq!(hot, b"abcdefghijkl"[..]);
    assert_eq!(cache.lookup(&file, 0, 12).unwrap().as_ptr(), hot.as_ptr());
    assert_eq!(reader.read_bytes(4, 4).unwrap(), b"efgh"[..]);
    let snapshot = metrics.snapshot();
    assert_eq!((snapshot.cache_hits, snapshot.cache_misses), (1, 1));
    assert_eq!(snapshot.read_requests, 1);
    assert_eq!(snapshot.bytes_read, 8);
    assert_eq!(snapshot.partial_prefetch_copy_bytes, 4);
    assert_eq!(scan_bytes.snapshot(), Some(20));
    assert_eq!(task_bytes.snapshot(), Some(20));
    assert_eq!(external.snapshot(), Some(12));
    assert_eq!(cached.snapshot(), Some(8));
}

// Six decoder ranges coalesce into five cold groups. The prepared middle of
// 0..8 leaves two missing segments, so a full read dispatches six segments.
const INPUT: &[u8] = b"abcdefghijklmnopqrstuvwx";
const RANGES: [Range<u64>; 6] = [22..24, 0..4, 12..14, 4..8, 18..20, 9..11];

fn options() -> FileReaderOptions {
    FileReaderOptions {
        coalesce_max_gap: 0,
        ..Default::default()
    }
}

fn gated_service(process: usize, source: usize) -> (Arc<FileRangeService>, Arc<GateSpawner>) {
    let gate = GateSpawner::new();
    let service = FileRangeService::new(
        NonZeroUsize::new(process).unwrap(),
        NonZeroUsize::new(source).unwrap(),
        NonZeroUsize::new(16).unwrap(),
        gate.clone(),
    );
    (service, gate)
}

struct ColdReader {
    directory: tempfile::TempDir,
    reader: BoundChunkReader,
    metrics: Arc<ReaderMetrics>,
    physical_bytes: ConnectorIoBytes,
}

impl ColdReader {
    fn new(service: &Arc<FileRangeService>, gate: &Arc<GateSpawner>, node: i32) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("ranges.bin");
        std::fs::write(&path, INPUT).unwrap();
        let identity = FileIdentity::new(path.to_string_lossy(), INPUT.len() as u64, None)
            .with_generation(crate::FileGeneration::immutable([1; 16], 41));
        let physical_bytes = ConnectorIoBytes::default();
        // An empty exact-range cache also bypasses whole-small-file probing.
        let (cache, policy) = range_cache();
        let file = FsAccessResolver::new()
            .with_file_cache(cache)
            .resolve_location(
                StorageAccessDomainId::from_bytes([17; 32]),
                path.to_string_lossy(),
                None,
            )
            .unwrap()
            .with_physical_read_bytes(Some(&physical_bytes))
            .bind(0, identity)
            .unwrap();
        let prepared = PreparedFileInput::new(&file, 2, BytesMut::from(&INPUT[2..6])).unwrap();
        let metrics = Arc::new(ReaderMetrics::default());
        let reader = BoundChunkReader::new(
            file,
            FileReadContext {
                turn: None,
                cancellation: FileCancellation::new(),
                deadline: None,
                runtime: Arc::new(TokioFileIoRuntime::new(Handle::current())),
                io_spawner: gate.clone(),
                range: Some(service.bind(
                    FileRangeScope::for_test(1, 0, 1, 1, 0, node).unwrap(),
                    Default::default(),
                    Default::default(),
                )),
            },
            Some(policy),
            metrics.clone(),
        )
        .with_prepared_input(Some(prepared))
        .unwrap();
        Self {
            directory,
            reader,
            metrics,
            physical_bytes,
        }
    }

    fn check_read(&self, bytes: Vec<Bytes>) {
        assert_eq!(bytes.len(), RANGES.len());
        for (range, bytes) in RANGES.into_iter().zip(bytes) {
            assert_eq!(bytes, INPUT[range.start as usize..range.end as usize]);
        }
        let metrics = self.metrics.snapshot();
        assert_eq!((metrics.cache_hits, metrics.cache_misses), (0, 5));
        assert_eq!(metrics.read_requests, 5);
        assert_eq!(metrics.partial_prefetch_copy_bytes, 4);
        assert_eq!(metrics.bytes_read, 12);
        assert_eq!(self.physical_bytes.snapshot(), Some(12));
    }
}

#[tokio::test]
async fn decoder_group_limit_and_source_segment_limit_are_independent() {
    for (groups, source, segments) in [(2, 6, 3), (4, 6, 5), (4, 4, 4), (4, 2, 2)] {
        let (service, gate) = gated_service(8, source);
        let cold = ColdReader::new(&service, &gate, 1);
        assert_eq!(cold.reader.range_concurrency().get(), 4);
        let read = read_buffered_ranges(
            &cold.reader,
            &RANGES,
            options(),
            NonZeroUsize::new(groups).unwrap(),
        );
        tokio::pin!(read);
        assert!(futures::poll!(&mut read).is_pending());
        // No segment has exited. Each cold group has exactly one cache miss,
        // including groups already waiting for a physical slot.
        assert_eq!(cold.metrics.snapshot().cache_misses, groups as u64);
        assert_eq!(gate.started(), segments);
        gate.release(6);
        cold.check_read(read.await.unwrap());
        assert_eq!(gate.started(), 6);
        service.drain().await.unwrap();
    }
}

#[tokio::test]
async fn two_readers_share_the_source_window_and_other_sources_share_the_process_window() {
    for process in [3, 4] {
        let (service, gate) = gated_service(process, 2);
        let first = ColdReader::new(&service, &gate, 1);
        let second = ColdReader::new(&service, &gate, 1);
        let other = ColdReader::new(&service, &gate, 2);
        let a = read_decoder_ranges_async(&first.reader, &RANGES, options());
        let b = read_decoder_ranges_async(&second.reader, &RANGES, options());
        let c = read_decoder_ranges_async(&other.reader, &RANGES, options());
        tokio::pin!(a, b, c);
        assert!(futures::poll!(&mut a).is_pending());
        assert_eq!(gate.started(), 2);
        assert!(futures::poll!(&mut b).is_pending());
        assert_eq!(gate.started(), 2);
        assert!(futures::poll!(&mut c).is_pending());
        assert_eq!(gate.started(), process);
        for cold in [&first, &second, &other] {
            assert_eq!(cold.metrics.snapshot().cache_misses, 4);
        }
        gate.release(18);
        let (a, b, c) = futures::join!(a, b, c);
        first.check_read(a.unwrap());
        second.check_read(b.unwrap());
        other.check_read(c.unwrap());
        assert_eq!(gate.started(), 18);
        service.drain().await.unwrap();
    }
}

#[tokio::test]
async fn decoder_reports_first_failure_and_stops_siblings_before_physical_exit() {
    let (service, gate) = gated_service(4, 1);
    let cold = ColdReader::new(&service, &gate, 1);
    let read = read_decoder_ranges_async(&cold.reader, &RANGES, options());
    tokio::pin!(read);
    assert!(futures::poll!(&mut read).is_pending());
    assert_eq!(cold.metrics.snapshot().cache_misses, 4);
    assert_eq!(gate.started(), 1);
    std::fs::remove_file(cold.directory.path().join("ranges.bin")).unwrap();
    gate.release(1);
    assert_eq!(read.await.unwrap_err().kind(), FileErrorKind::NotFound);
    // The first segment's exit dispatched one sibling before the decoder
    // received the error. Only that sibling can still own the source slot.
    assert_eq!(gate.started(), 2);
    assert!(futures::poll!(std::pin::pin!(service.drain())).is_pending());
    gate.release(1);
    service.drain().await.unwrap();
    assert_eq!(gate.started(), 2);
    assert_eq!(cold.metrics.snapshot().read_requests, 0);
    assert_eq!(cold.physical_bytes.snapshot(), Some(0));
}
