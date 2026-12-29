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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::FutureExt;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, StorageAccessDomainId,
};
use novarocks_fs::file_system_cache::{MemoryScope, MemoryStore};

const TTL: Duration = Duration::from_secs(10);
const DOMAIN: StorageAccessDomainId = StorageAccessDomainId::from_bytes([1; 32]);

fn scope(name: &str) -> MemoryScope {
    MemoryScope::new(CatalogHandle::new(
        CatalogName::parse(name).unwrap(),
        CatalogVersion::from_bytes([2; 32]),
    ))
}

fn timed(capacity: u64) -> (MemoryStore, Arc<AtomicU64>) {
    let seconds = Arc::new(AtomicU64::new(0));
    let observed = Arc::clone(&seconds);
    let start = Instant::now();
    let store = MemoryStore::with_clock(capacity, 64, TTL, move || {
        start + Duration::from_secs(observed.load(Ordering::Relaxed))
    });
    (store, seconds)
}

#[test]
fn empty_files_are_known_and_slices_charge_only_the_compact_copy() {
    let lake = scope("lake");
    let key = lake.key(DOMAIN, "s3://bucket/a");
    let empty_weight = key.weight();
    assert!(empty_weight > 0);
    let store = MemoryStore::new(empty_weight + 4, 4, TTL);
    assert!(store.publish(key.clone(), Bytes::new()));
    assert_eq!(store.lookup(&key), Some(Bytes::new()));
    store.invalidate(key.location());
    let large = Bytes::from(vec![7; 65536]);
    assert!(!store.publish(key.clone(), large.slice(0..5)));
    assert!(store.publish(key.clone(), large.slice(0..4)));
    assert_eq!(store.lookup(&key).unwrap().as_ref(), &[7; 4]);
    let stats = store.snapshot();
    assert_eq!(stats.retained_bytes, empty_weight + 4);
    assert_eq!(stats.catalogs["lake"].fills, 2);
    assert_eq!(stats.catalogs["lake"].filled_bytes, 4);
    let small = MemoryStore::new(empty_weight + 3, 4, TTL);
    assert!(!small.publish(key, large.slice(0..4)));
    assert_eq!(small.snapshot().retained_bytes, 0);
}

#[test]
fn hits_and_duplicate_publications_do_not_extend_write_ttl() {
    let (store, seconds) = timed(4096);
    let key = scope("lake").key(DOMAIN, "s3://bucket/x");
    let input = Bytes::from_static(b"abc");
    assert!(store.publish(key.clone(), input.clone()));
    seconds.store(9, Ordering::Relaxed);
    let pinned = store.lookup(&key).unwrap();
    assert!(!store.publish(key.clone(), input.clone()));
    seconds.store(10, Ordering::Relaxed);
    assert!(store.lookup(&key).is_none());
    assert_eq!(store.snapshot().retained_bytes, 0);
    assert_eq!(pinned, input);
    assert!(store.publish(key.clone(), input.clone()));
    assert_eq!(store.lookup(&key), Some(input));
    assert_eq!(store.snapshot().evictions, 1);
}

#[test]
fn least_recently_used_eviction_is_shared_across_catalogs_and_pins_survive() {
    let lake = scope("lake");
    let other = scope("snow");
    let a = lake.key(DOMAIN, "s3://bucket/a");
    let b = other.key(DOMAIN, "s3://bucket/b");
    let c = lake.key(DOMAIN, "s3://bucket/c");
    let body = Bytes::from_static(b"xyz");
    let weight = a.weight() + body.len() as u64;
    let store = MemoryStore::new(2 * weight, 64, TTL);
    assert!(store.publish(a.clone(), body.clone()));
    assert!(store.publish(b.clone(), body.clone()));
    let pinned = store.lookup(&b).unwrap();
    assert!(store.lookup(&a).is_some());
    assert!(store.publish(c.clone(), body.clone()));
    assert!(store.lookup(&b).is_none());
    assert!(store.lookup(&a).is_some());
    assert!(store.lookup(&c).is_some());
    assert_eq!(pinned, body);
    let stats = store.snapshot();
    assert_eq!(stats.retained_bytes, 2 * weight);
    assert_eq!(stats.evictions, 1);
    assert_eq!(stats.catalogs["lake"].fills, 2);
    assert_eq!(stats.catalogs["snow"].fills, 1);
    assert_eq!(stats.catalogs["snow"].misses, 1);
}

#[test]
fn expansion_reclaims_expired_entries_and_releases_space_on_cancellation() {
    let key = scope("lake").key(DOMAIN, "s3://bucket/x");
    let body = Bytes::from_static(b"abcd");
    let weight = key.weight() + body.len() as u64;
    let (store, seconds) = timed(weight);
    assert!(store.publish(key.clone(), body.clone()));
    assert!(store.try_expand(4).is_none());
    seconds.store(10, Ordering::Relaxed);
    let mut reading = Box::pin(async {
        let _permit = store.try_expand(4).unwrap();
        std::future::pending::<()>().await;
    });
    assert!(reading.as_mut().now_or_never().is_none());
    assert_eq!(store.snapshot().expanding_bytes, 4);
    assert!(!store.publish(key.clone(), body.clone()));
    drop(reading);
    assert_eq!(store.snapshot().expanding_bytes, 0);
    assert!(store.publish(key.clone(), body.clone()));
    assert_eq!(store.lookup(&key), Some(body));
}

#[test]
fn cold_readers_publish_once_and_keep_access_domains_and_bindings_separate() {
    let lake = scope("lake");
    let file = "s3://bucket/list/a";
    let key = lake.key(DOMAIN, file);
    let store = MemoryStore::new(4096, 4, TTL);
    let publish = || store.publish(key.clone(), Bytes::from_static(b"abcd"));
    std::thread::scope(|threads| {
        let left = threads.spawn(publish);
        let right = threads.spawn(publish);
        assert_ne!(left.join().unwrap(), right.join().unwrap());
    });
    assert_eq!(store.snapshot().catalogs["lake"].fills, 1);
    assert!(
        store
            .lookup(&lake.key(StorageAccessDomainId::from_bytes([3; 32]), file))
            .is_none()
    );
    assert!(store.lookup(&scope("lake").key(DOMAIN, file)).is_none());
    assert!(store.lookup(&scope("snow").key(DOMAIN, file)).is_none());
    let outside = lake.key(DOMAIN, "s3://bucket/other/b");
    assert!(store.publish(outside.clone(), Bytes::from_static(b"efgh")));
    store.invalidate_prefix("s3://bucket/list/");
    assert!(store.lookup(&key).is_none());
    assert!(store.lookup(&outside).is_some());
}

#[test]
fn disabled_cache_never_reserves_or_reports_a_lookup() {
    let key = scope("lake").key(DOMAIN, "s3://bucket/x");
    for store in [
        MemoryStore::new(0, 4, TTL),
        MemoryStore::new(4096, 4, Duration::ZERO),
    ] {
        assert!(!store.accepts(0));
        assert!(store.try_expand(1).is_none());
        assert!(store.lookup(&key).is_none());
        assert!(!store.publish(key.clone(), Bytes::new()));
        let stats = store.snapshot();
        assert_eq!(stats.retained_bytes, 0);
        assert!(stats.catalogs.is_empty());
    }
}

#[test]
fn cold_delivery_hot_delivery_and_direct_source_observations_are_independent() {
    let store = MemoryStore::new(2 << 20, 1 << 20, TTL);
    let key = scope("lake").key(DOMAIN, "s3://bucket/x");
    assert!(store.lookup(&key).is_none());
    assert!(store.publish(key.clone(), Bytes::from(vec![3; 1 << 20])));
    store.record_read("lake", 64 << 10, 1 << 20);
    let hot = store.lookup(&key).unwrap();
    assert_eq!(hot.slice(..64 << 10).len(), 64 << 10);
    store.record_read("lake", 64 << 10, 0);
    assert!(store.try_expand((1 << 20) + 1).is_none());
    store.record_bypass("lake");
    store.record_read("lake", 0, 17);
    store.record_failure("lake");
    store.record_failed_bytes("lake", 7);
    let stats = &store.snapshot().catalogs["lake"];
    assert_eq!((stats.hits, stats.misses, stats.fills), (1, 1, 1));
    assert_eq!((stats.bypasses, stats.failures), (1, 1));
    assert_eq!(stats.bytes_read_from_cache, 128 << 10);
    assert_eq!(stats.bytes_read_externally, (1 << 20) + 17);
    assert_eq!(stats.failed_read_bytes, 7);
}
