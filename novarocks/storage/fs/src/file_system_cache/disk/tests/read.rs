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
    for truncate in [false, true] {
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
        gate.release(1);
        let result = request.result_ready().await;
        if truncate {
            assert!(result.is_err());
            assert_eq!(fixture.counts(), (0, 0, 24 * M));
            assert_eq!(fixture.store.snapshot()[0].entries, 1);
        } else {
            assert_eq!(result.unwrap(), fixture.source[..16 * M as usize]);
            assert_eq!(fixture.counts(), (16 * M, 0, 30 * M));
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
