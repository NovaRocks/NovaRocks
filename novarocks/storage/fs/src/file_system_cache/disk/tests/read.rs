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

//! Control the private range dispatch boundary so the last fill-only read
//! cannot complete until both delivery counters have been inspected.
use super::super::{DiskConfig, DiskDirectory, DiskScope, DiskStore};
use crate::range_service::GateSpawner;
use crate::{
    BoundFile, FileCancellation, FileGeneration, FileIdentity, FileRangeClass, FileRangeRequest,
    FileRangeScope, FileRangeService, FileRangeStart, FileReadRange, FsAccessResolver,
    PreparedFileInput,
};
use bytes::BytesMut;
use novarocks_connector_api::connector::ConnectorIoBytes;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, StorageAccessDomainId,
};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

const M: u64 = 1024 * 1024;

struct Fixture {
    dir: tempfile::TempDir,
    store: Arc<DiskStore>,
    source: Vec<u8>,
    file: BoundFile,
    scan: ConnectorIoBytes,
    cache: ConnectorIoBytes,
    external: ConnectorIoBytes,
}
fn scope() -> DiskScope {
    DiskScope::stable(
        &CatalogHandle::new(
            CatalogName::parse("lake").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        ),
        &[2; 32],
    )
}
fn range(offset: u64, len: u64) -> FileReadRange {
    FileReadRange::bounded(offset, len).unwrap()
}

impl Fixture {
    fn new(size: u64, page: u64, ttl: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let source = (0..size).map(|at| (at % 251) as u8).collect::<Vec<_>>();
        let path = dir.path().join("input");
        std::fs::write(&path, &source).unwrap();
        let store = DiskStore::open(DiskConfig {
            directories: vec![DiskDirectory {
                path: dir.path().join("pages"),
                capacity: size * 2,
            }],
            page_size: page,
            ttl: Duration::from_secs(ttl),
        })
        .unwrap();
        store.recover().unwrap();
        let scan = ConnectorIoBytes::default();
        let cache = ConnectorIoBytes::default();
        let external = ConnectorIoBytes::default();
        let bytes = scan.child_with_read_sources(cache.clone(), external.clone());
        let file = FsAccessResolver::new()
            .resolve_location(
                StorageAccessDomainId::from_bytes([7; 32]),
                path.to_string_lossy(),
                None,
            )
            .unwrap()
            .with_authorized_pages(store.bind(scope(), None))
            .with_physical_read_bytes(Some(&bytes))
            .bind(
                0,
                FileIdentity::new(path.to_string_lossy(), size, None)
                    .with_generation(FileGeneration::immutable([1; 16], 1)),
            )
            .unwrap();
        Self {
            dir,
            store,
            source,
            file,
            scan,
            cache,
            external,
        }
    }
    fn counts(&self) -> (u64, u64, u64) {
        let stats = self.store.catalog_stats();
        let cached = self.cache.snapshot().unwrap();
        let external = self.external.snapshot().unwrap();
        assert_eq!(stats["lake"].bytes_read_from_cache, cached);
        assert_eq!(stats["lake"].bytes_read_externally, external);
        (self.scan.snapshot().unwrap(), cached, external)
    }
    fn request(
        &self,
        len: u64,
        present: Option<PreparedFileInput>,
    ) -> (Arc<GateSpawner>, Arc<FileRangeService>, FileRangeRequest) {
        let spawner = GateSpawner::new();
        let one = NonZeroUsize::new(1).unwrap();
        let service = FileRangeService::new(one, one, one, spawner.clone());
        let scope = FileRangeScope::for_test(1, 0, 1, 1, 0, 1).unwrap();
        let FileRangeStart::Started(request) = service
            .bind(scope, Default::default(), Default::default())
            .try_start_with_present(
                FileRangeClass::Demand,
                self.file.clone(),
                range(0, len),
                FileCancellation::new(),
                present,
            )
            .unwrap()
        else {
            panic!("unexpected deferred request")
        };
        (spawner, service, request)
    }
}

#[tokio::test]
async fn only_verified_prefixes_reduce_expanded_source_ranges() {
    for (seed, cached, source) in [
        (None, 0, 30),
        (Some(0), 15, 15),
        (Some(1), 0, 30),
        (Some(2), 16, 0),
    ] {
        let fixture = Fixture::new(30 * M, 15 * M, 600);
        let stop = FileCancellation::new();
        if let Some(seed) = seed {
            let warm = if seed == 2 {
                range(0, 30 * M)
            } else {
                range(seed * 15 * M, 1)
            };
            fixture.file.read(warm, &stop).await.unwrap();
        }
        let (start, _, before) = fixture.counts();
        let (spawner, service, mut request) = fixture.request(16 * M, None);
        spawner.release(5);
        assert_eq!(
            request.result_ready().await.unwrap(),
            fixture.source[..16 * M as usize]
        );
        request.drained().await.unwrap();
        assert_eq!(
            fixture.counts(),
            (start + 16 * M, cached * M, before + source * M)
        );
        service.close_admission();
        service.drain().await.unwrap();
    }
}

async fn wait_started(spawner: &GateSpawner, count: usize) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while spawner.started() < count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fill_only_tail_controls_delivery_even_after_target_is_complete() {
    use futures::FutureExt;
    for (truncate, remove_temp) in [(false, false), (true, false), (false, true)] {
        let fixture = Fixture::new(30 * M, 15 * M, 600);
        let (gate, service, mut request) = fixture.request(16 * M, None);
        gate.release(3);
        wait_started(&gate, 4).await;
        assert!(request.result_ready().now_or_never().is_none());
        assert_eq!(fixture.counts(), (0, 0, 16 * M));
        gate.release(1);
        wait_started(&gate, 5).await;
        assert!(request.result_ready().now_or_never().is_none());
        assert_eq!(fixture.counts(), (0, 0, 24 * M));
        if truncate {
            std::fs::OpenOptions::new()
                .write(true)
                .open(fixture.dir.path().join("input"))
                .unwrap()
                .set_len(25 * M)
                .unwrap();
        }
        if remove_temp {
            let root = fixture.dir.path().join("pages/.novarocks-pages-v1");
            let temp = std::fs::read_dir(root)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.extension().is_some_and(|ext| ext == "tmp"))
                .unwrap();
            std::fs::remove_file(temp).unwrap();
        }
        gate.release(1);
        let result = request.result_ready().await;
        if truncate {
            assert!(result.is_err());
            assert_eq!(fixture.counts(), (0, 0, 24 * M));
            assert_eq!(fixture.store.snapshot()[0].entries, 1);
        } else {
            assert_eq!(result.unwrap(), fixture.source[..16 * M as usize]);
            assert_eq!(fixture.counts(), (16 * M, 0, 30 * M));
            if remove_temp {
                let snapshot = fixture.store.snapshot()[0];
                assert_eq!(snapshot.entries, 1);
                assert_eq!(snapshot.fill_failures, 1);
            }
        }
        request.drained().await.unwrap();
        service.close_admission();
        service.drain().await.unwrap();
    }
}

#[tokio::test]
async fn middle_cover_is_private_and_a_prepared_hit_is_only_accepted_once() {
    let f = Fixture::new(M, M, 600);
    for attempt in 0..3 {
        let present = PreparedFileInput::new(&f.file, 4, BytesMut::from(&f.source[4..8])).unwrap();
        let (gate, service, mut request) = f.request(12, Some(present));
        gate.release(2);
        let mut input = request.prepared_input_ready().await.unwrap();
        assert_eq!(input.bytes(), &f.source[..12]);
        assert_eq!(f.counts(), (0, 0, M));
        if attempt == 2 {
            input.clone().accept();
            assert_eq!(f.counts(), (0, 0, M));
            input.accept();
            input.accept();
            assert_eq!(f.counts(), (8, 8, M));
        }
        request.drained().await.unwrap();
        service.close_admission();
        service.drain().await.unwrap();
    }
    let input = PreparedFileInput::new(&f.file, 0, BytesMut::from(&f.source[..12])).unwrap();
    let (gate, service, mut request) = f.request(12, Some(input));
    assert_eq!(request.result_ready().await.unwrap(), f.source[..12]);
    assert_eq!(gate.started(), 0);
    assert_eq!(f.counts(), (8, 8, M));
    request.drained().await.unwrap();
    service.close_admission();
    service.drain().await.unwrap();
}

#[tokio::test]
async fn repeated_reader_range_charges_delivery_on_both_hits_and_zero_ttl_bypasses() {
    const CHUNK: u64 = 64 * 1024;
    let stop = FileCancellation::new();
    for ttl in [0, 600] {
        let f = Fixture::new(M, M, ttl);
        for pass in 0..2 {
            let (scan, cache, external) = f.counts();
            let mut target = vec![0; CHUNK as usize];
            f.file
                .read_into(range(CHUNK, CHUNK), &mut target, &stop)
                .await
                .unwrap();
            assert_eq!(target, f.source[CHUNK as usize..(2 * CHUNK) as usize]);
            let (physical, cached, fetched) = f.counts();
            let delta = (physical - scan, cached - cache, fetched - external);
            if ttl == 0 {
                assert_eq!(delta, (CHUNK, 0, CHUNK));
            } else if pass == 0 {
                assert_eq!(delta, (CHUNK, 0, M));
            } else {
                assert_eq!(delta, (CHUNK, CHUNK, 0));
            }
        }
        let stats = &f.store.catalog_stats()["lake"];
        let operations = (stats.hits, stats.misses, stats.bypasses);
        if ttl == 0 {
            assert_eq!(operations, (0, 0, 2));
            assert_eq!(f.store.snapshot()[0].entries, 0);
        } else {
            assert_eq!(operations, (1, 1, 0));
            assert_eq!(f.store.snapshot()[0].entries, 1);
        }
    }
}

#[tokio::test]
async fn exact_ranges_on_zero_ttl_pressure_unknown_generation_and_narrow_authorization() {
    let stop = FileCancellation::new();
    for ttl in [0, 600] {
        let f = Fixture::new(M, M, ttl);
        let read = range(4, 65536);
        let mut target = vec![0u8; 65536];
        f.file.read_into(read, &mut target, &stop).await.unwrap();
        assert_eq!(target, f.source[4..65540]);
        let first = if ttl == 0 { 65536 } else { M };
        assert_eq!(f.counts(), (65536, 0, first));
        let restricted = f
            .file
            .access()
            .clone()
            .with_authorized_pages(f.store.bind(scope(), Some(4..65540)))
            .bind(0, f.file.identity().clone())
            .unwrap();
        assert!(restricted.read(range(3, 1), &stop).await.is_err());
        f.store.shrink();
        f.file.read(read, &stop).await.unwrap();
        assert_eq!(f.counts(), (131072, 0, first + 65536));
        f.store.recover().unwrap();
        let unpinned = f
            .file
            .access()
            .bind(
                0,
                FileIdentity::new(f.dir.path().join("input").to_string_lossy(), M, None),
            )
            .unwrap();
        unpinned.read(read, &stop).await.unwrap();
        assert_eq!(f.counts(), (196608, 0, first + 131072));
        let newer = restricted
            .access()
            .bind(
                0,
                f.file
                    .identity()
                    .clone()
                    .with_generation(FileGeneration::immutable([1; 16], 2)),
            )
            .unwrap();
        newer.read(read, &stop).await.unwrap();
        assert_eq!(f.counts(), (262144, 0, first + 196608));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn source_replacement_cannot_complete_a_partly_hot_pinned_file() {
    let f = Fixture::new(2 * M, M, 600);
    let stop = FileCancellation::new();
    let path = f.dir.path().join("input");
    let bind = || {
        f.file
            .access()
            .bind(0, FileIdentity::new(path.to_string_lossy(), 2 * M, None))
            .unwrap()
    };
    let pinned = bind().pin_generation([1; 16], 1, &stop).await.unwrap();
    pinned.read(range(0, 1), &stop).await.unwrap();
    let replacement = f.dir.path().join("second");
    std::fs::write(&replacement, vec![5; 2 * M as usize]).unwrap();
    std::fs::rename(replacement, &path).unwrap();
    assert_eq!(
        pinned
            .read(FileReadRange::WholeFile, &stop)
            .await
            .unwrap_err()
            .kind(),
        crate::FileErrorKind::Conflict
    );
    assert_eq!(f.counts(), (1, 0, M));
    let new = bind().pin_generation([1; 16], 1, &stop).await.unwrap();
    assert_eq!(new.read(range(0, 1), &stop).await.unwrap(), [5][..]);
    assert_eq!(f.counts(), (2, 0, 2 * M));
}

#[tokio::test]
async fn delayed_publication_does_not_hold_the_range_or_extend_scan_accounting() {
    let mut f = Fixture::new(M, M, 600);
    let (send, recv) = std::sync::mpsc::channel();
    let config = DiskConfig {
        directories: vec![DiskDirectory {
            path: f.dir.path().join("other"),
            capacity: M,
        }],
        page_size: M,
        ttl: Duration::from_secs(600),
    };
    let store = DiskStore::open_observed(config.clone(), Default::default(), move |work| {
        send.send(work).unwrap()
    })
    .unwrap();
    store.recover().unwrap();
    let bind = |store: &Arc<DiskStore>| {
        FsAccessResolver::new()
            .resolve_location(
                StorageAccessDomainId::from_bytes([7; 32]),
                f.dir.path().join("input").to_string_lossy(),
                None,
            )
            .unwrap()
            .with_authorized_pages(store.bind(scope(), None))
            .with_physical_read_bytes(Some(
                &f.scan
                    .child_with_read_sources(f.cache.clone(), f.external.clone()),
            ))
            .bind(
                0,
                FileIdentity::new(f.dir.path().join("input").to_string_lossy(), M, None)
                    .with_generation(FileGeneration::immutable([1; 16], 1)),
            )
            .unwrap()
    };
    f.file = bind(&store);
    f.store = store;
    let (gate, service, mut request) = f.request(65536, None);
    gate.release(2);
    assert_eq!(request.result_ready().await.unwrap(), f.source[..65536]);
    request.drained().await.unwrap();
    drop(request);
    service.close_admission();
    service.drain().await.unwrap();
    assert_eq!(f.counts(), (65536, 0, M));
    assert_eq!(f.store.snapshot()[0].reserved, M);
    let finish = recv.try_recv().unwrap();
    // The only directory is still fully reserved. Read just the original range.
    f.file
        .read(range(0, 1), &FileCancellation::new())
        .await
        .unwrap();
    assert_eq!(f.counts(), (65537, 0, M + 1));
    finish();
    assert_eq!(f.store.snapshot()[0].used, M);
    drop(f.file);
    drop(f.store);
    let restart = DiskStore::open(config).unwrap();
    restart.recover().unwrap();
    let file = bind(&restart);
    assert_eq!(
        file.read(range(0, 1), &FileCancellation::new())
            .await
            .unwrap(),
        [0][..]
    );
    assert_eq!(restart.catalog_stats()["lake"].bytes_read_from_cache, 1);
    assert_eq!(restart.catalog_stats()["lake"].bytes_read_externally, 0);
}

#[tokio::test]
async fn whole_file_of_unknown_size_does_not_become_an_empty_hit() {
    let f = Fixture::new(M, M, 600);
    let id =
        FileIdentity::new("input", 0, None).with_generation(FileGeneration::immutable([1; 16], 1));
    let file = f.file.access().bind(0, id.clone()).unwrap();
    let stop = FileCancellation::new();
    assert_eq!(
        file.read(FileReadRange::WholeFile, &stop).await.unwrap(),
        f.source
    );
    assert_eq!(f.counts(), (M, 0, M));
    let restricted = f
        .file
        .access()
        .clone()
        .with_authorized_pages(f.store.bind(scope(), Some(0..10)))
        .bind(0, id)
        .unwrap();
    assert!(
        restricted
            .read(FileReadRange::WholeFile, &stop)
            .await
            .is_err()
    );
    assert_eq!(f.counts(), (M, 0, M));
}

#[tokio::test]
async fn outstanding_lookup_reserves_one_continuation_and_releases_it_on_hit() {
    let f = Fixture::new(M, M, 600);
    f.file
        .read(range(0, 1), &FileCancellation::new())
        .await
        .unwrap();
    let (gate, service, mut request) = f.request(1024, None);
    let binding = service.bind(
        FileRangeScope::for_test(2, 0, 1, 1, 0, 1).unwrap(),
        Default::default(),
        Default::default(),
    );
    let start = || {
        binding
            .try_start(
                FileRangeClass::Prefetch,
                f.file.clone(),
                range(0, 1024),
                FileCancellation::new(),
            )
            .unwrap()
    };
    assert!(matches!(start(), FileRangeStart::Deferred));
    gate.release(1);
    assert_eq!(request.result_ready().await.unwrap(), f.source[..1024]);
    request.drained().await.unwrap();
    let FileRangeStart::Started(mut next) = start() else {
        panic!("lookup did not return the queue position")
    };
    next.request_stop();
    gate.release(1);
    assert!(next.result_ready().await.is_err());
    next.drained().await.unwrap();
    assert_eq!(f.counts(), (1025, 1024, M));
    service.close_admission();
    service.drain().await.unwrap();
}
