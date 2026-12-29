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

//! White-box tests need the private writer, clock and directory inventory to
//! distinguish a cached page from a source read and verify outstanding charges.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use tempfile::TempDir;

use super::super::directories::DiskStore;
use super::super::entry::Writing;
use super::super::recovery::Recovery;
use super::super::store::Directory;
use super::super::{DiskConfig, DiskDirectory, PageKey};

fn config(root: &TempDir, capacities: &[u64]) -> DiskConfig {
    DiskConfig {
        directories: capacities
            .iter()
            .enumerate()
            .map(|(i, &capacity)| DiskDirectory {
                path: root.path().join(i.to_string()),
                capacity,
            })
            .collect(),
        page_size: 64 * 1024,
        ttl: Duration::from_secs(3600),
    }
}

fn key(slot: u8) -> PageKey {
    PageKey {
        digest: [slot; 32],
        persistent: true,
    }
}

fn publish(store: &DiskStore, page: PageKey, data: &[u8]) {
    let fill = store.reserve(page, data.len()).unwrap();
    assert!(fill.write(0, data));
    fill.complete(0..data.len());
}

#[test]
fn startup_requires_valid_page_sizes_and_exclusive_directories() {
    let root = tempfile::tempdir().unwrap();
    assert!(DiskStore::open(config(&root, &[])).is_err());
    let mut input = config(&root, &[1]);
    for size in [64 * 1024 - 1, 15 * 1024 * 1024 + 1] {
        input.page_size = size;
        assert!(DiskStore::open(input.clone()).is_err());
    }
    input.page_size = 15 * 1024 * 1024;
    let store = DiskStore::open(input.clone()).unwrap();
    assert_eq!(store.page_size(), input.page_size);
    assert!(DiskStore::open(input.clone()).is_err());
    assert!(!store.can_fill(1));
    assert!(store.reserve(key(0), 1).is_none());
    store.recover().unwrap();
    assert!(store.can_fill(1));
    assert!(!store.can_fill(2));
    publish(&store, key(0), b"x");
    assert!(store.read(key(0), 1, 0, &mut [0]));
    drop(store);
    input.directories.push(input.directories[0].clone());
    assert!(DiskStore::open(input).is_err());
}

#[test]
fn no_reuse_with_zero_capacity_or_zero_effective_lifetime() {
    let root = tempfile::tempdir().unwrap();
    for (capacity, millis) in [(0, 1000), (4, 0), (4, 499)] {
        let mut input = config(&root, &[capacity]);
        input.ttl = Duration::from_millis(millis);
        let store = DiskStore::open(input).unwrap();
        store.recover().unwrap();
        assert!(!store.can_fill(4));
        assert!(store.reserve(key(0), 4).is_none());
        assert!(!store.read(key(0), 4, 0, &mut [0; 4]));
    }
}

#[test]
fn directory_budgets_include_pending_fills_and_evict_independently() {
    let root = tempfile::tempdir().unwrap();
    let store = DiskStore::open(config(&root, &[4, 12])).unwrap();
    store.recover().unwrap();
    let pending = store.reserve(key(0), 4).unwrap();
    assert!(store.reserve(key(0), 4).is_none());
    publish(&store, key(4), b"aaaa");
    publish(&store, key(5), b"bbbb");
    publish(&store, key(6), b"cccc");
    let stats = store.snapshot();
    assert_eq!((stats[0].used, stats[0].reserved), (0, 4));
    assert_eq!((stats[1].used, stats[1].reserved), (12, 0));
    assert!(pending.write(0, b"xxxx"));
    pending.complete(0..4);
    assert!(store.read(key(4), 4, 0, &mut [0; 4]));
    publish(&store, key(7), b"dddd");
    assert!(!store.read(key(5), 4, 0, &mut [0; 4]));
    assert!(store.read(key(0), 4, 0, &mut [0; 4]));
    publish(&store, key(1), b"yyyy");
    assert!(!store.read(key(0), 4, 0, &mut [0; 4]));
    let stats = store.snapshot();
    assert_eq!((stats[0].used, stats[0].evictions), (4, 1));
    assert_eq!((stats[1].used, stats[1].evictions), (12, 1));
}

#[test]
fn failed_removal_does_not_free_the_directory_budget() {
    let root = tempfile::tempdir().unwrap();
    let input = config(&root, &[4, 12]);
    let private = input.directories[0].path.join(".novarocks-pages-v1");
    let store = DiskStore::open(input).unwrap();
    store.recover().unwrap();
    publish(&store, key(0), b"data");
    let path = fs::read_dir(&private)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    // A directory at the old name makes unlink fail even for privileged tests.
    fs::rename(&path, private.join("retained")).unwrap();
    fs::create_dir(path).unwrap();
    assert!(store.reserve(key(1), 4).is_none());
    let stats = store.snapshot()[0];
    assert_eq!((stats.entries, stats.used, stats.reserved), (0, 4, 0));
    publish(&store, key(4), b"more");
    assert_eq!(store.snapshot()[1].used, 4);
}

#[test]
fn restart_recovers_only_persistent_pages_and_finds_them_after_reordering() {
    let root = tempfile::tempdir().unwrap();
    let mut input = config(&root, &[4, 12]);
    let private = input.directories[0].path.join(".novarocks-pages-v1");
    let local = PageKey {
        persistent: false,
        ..key(4)
    };
    {
        let store = DiskStore::open(input.clone()).unwrap();
        store.recover().unwrap();
        publish(&store, key(0), b"keep");
        publish(&store, local, b"cold");
        assert!(store.read(local, 4, 0, &mut [0; 4]));
    }
    let other = private.join("other.page");
    fs::write(&other, b"unrelated").unwrap();
    let mut unfinished = Writing::create(&private).unwrap();
    unfinished.write(0, b"lost").unwrap();
    unfinished
        .seal(key(1), 4, std::time::SystemTime::now())
        .unwrap();
    let (_, temporary) = unfinished.file.keep().unwrap();
    input.directories.reverse();
    let store = DiskStore::open(input).unwrap();
    assert!(!store.read(key(0), 4, 0, &mut [0; 4]));
    store.recover().unwrap();
    let mut data = [0; 4];
    assert!(store.read(key(0), 4, 0, &mut data));
    assert_eq!(&data, b"keep");
    assert!(!store.read(local, 4, 0, &mut data));
    assert!(!store.read(key(1), 4, 0, &mut data));
    assert!(store.reserve(key(0), 4).is_none());
    let stats = store.snapshot();
    assert_eq!((stats[0].entries, stats[0].used), (0, 0));
    assert_eq!((stats[1].entries, stats[1].used), (1, 4));
    assert!(!temporary.exists());
    assert_eq!(fs::read(other).unwrap(), b"unrelated");
}

#[test]
fn restart_and_hits_preserve_the_original_expiration() {
    let root = tempfile::tempdir().unwrap();
    let seconds = Arc::new(AtomicU64::new(100));
    let open = || {
        let time = seconds.clone();
        let dir = Directory::with_clock(root.path(), 4, Duration::from_secs(2), move || {
            UNIX_EPOCH + Duration::from_secs(time.load(Ordering::Relaxed))
        })
        .unwrap();
        Recovery::new().run_if([&dir], || true).unwrap();
        dir
    };
    {
        let dir = open();
        let fill = dir.reserve(key(0), 4).unwrap();
        assert!(fill.write(0, b"data"));
        fill.complete(0..4);
    }
    seconds.store(101, Ordering::Relaxed);
    let dir = open();
    assert!(dir.read(key(0), 4, 0, &mut [0; 4]));
    seconds.store(102, Ordering::Relaxed);
    assert!(!dir.read(key(0), 4, 0, &mut [0; 4]));
    assert_eq!(dir.snapshot().used, 0);
}

#[test]
fn pressure_drops_storage_for_indexes_but_keeps_pending_and_published_bytes() {
    let root = tempfile::tempdir().unwrap();
    let store = DiskStore::open(config(&root, &[1024])).unwrap();
    store.recover().unwrap();
    for i in 0..32 {
        publish(&store, key(i), &[i; 4]);
    }
    let pending = store.reserve(key(32), 4).unwrap();
    assert!(pending.write(0, b"late"));
    let before = store.snapshot()[0];
    assert_eq!(before.entries, 32);
    store.shrink();
    let paused = store.snapshot()[0];
    assert_eq!(paused.entries, 0);
    assert!(paused.index_capacity < before.index_capacity);
    assert_eq!((paused.used, paused.reserved), (128, 4));
    assert!(!store.can_fill(4));
    assert!(store.reserve(key(33), 4).is_none());
    assert!(!store.read(key(0), 4, 0, &mut [0; 4]));

    store.recover().unwrap();
    let restored = store.snapshot()[0];
    assert_eq!(
        (restored.entries, restored.used, restored.reserved),
        (32, 128, 4)
    );
    pending.complete(0..4);
    assert_eq!(store.snapshot()[0].reserved, 0);
    assert!(!store.read(key(32), 4, 0, &mut [0; 4]));
    assert!(store.read(key(0), 4, 0, &mut [0; 4]));
    publish(&store, key(33), b"next");
    assert!(store.read(key(33), 4, 0, &mut [0; 4]));
    let stopping = store.reserve(key(34), 4).unwrap();
    assert!(stopping.write(0, b"exit"));
    store.stop();
    stopping.complete(0..4);
    let stopped = store.snapshot()[0];
    assert_eq!(
        (stopped.used, stopped.reserved, stopped.entries),
        (132, 0, 0)
    );
    store.shrink();
    store.recover().unwrap();
    assert!(!store.can_fill(4));
    assert!(store.reserve(key(34), 4).is_none());
}

#[test]
fn pressure_interrupts_an_inventory_between_directories() {
    let root = tempfile::tempdir().unwrap();
    let dirs: Vec<_> = config(&root, &[4, 8])
        .directories
        .iter()
        .map(|dir| Directory::open(&dir.path, dir.capacity, Duration::from_secs(60)).unwrap())
        .collect();
    let recovery = Recovery::new();
    let pass = dirs.iter().inspect(|dir| {
        if Arc::ptr_eq(dir, &dirs[1]) {
            assert!(dirs[0].ready());
            assert!(!dirs[1].ready());
            recovery.suspend(&dirs, false);
        }
    });
    recovery.run_if(pass, || true).unwrap();
    assert!(dirs.iter().all(|dir| !dir.ready()));
    recovery.run_if(&dirs, || true).unwrap();
    assert!(dirs.iter().all(|dir| dir.ready()));
}

#[test]
fn a_failed_inventory_can_retry_without_blocking_other_directories() {
    let root = tempfile::tempdir().unwrap();
    let input = config(&root, &[4, 12]);
    let private = input.directories[0].path.join(".novarocks-pages-v1");
    let moved = root.path().join("moved");
    let store = DiskStore::open(input).unwrap();
    fs::rename(&private, &moved).unwrap();
    assert!(store.recover().is_err());
    let partial = store.snapshot();
    assert!(!partial[0].ready);
    assert!(partial[1].ready);
    publish(&store, key(4), b"data");
    fs::rename(&moved, &private).unwrap();
    store.recover().unwrap();
    assert!(store.snapshot()[0].ready);
    assert!(store.read(key(4), 4, 0, &mut [0; 4]));
}

#[test]
fn pressure_recovery_waits_for_clearance_and_never_reopens_stopped_directories() {
    let root = tempfile::tempdir().unwrap();
    let store = DiskStore::open(config(&root, &[65536])).unwrap();
    store.recover().unwrap();
    assert!(store.snapshot()[0].ready);
    store.set_pressure(true);
    store.recover().unwrap();
    assert!(!store.snapshot()[0].ready);
    store.set_pressure(false);
    assert!(store.snapshot()[0].ready);
    store.set_pressure(true);
    store.stop();
    store.set_pressure(false);
    assert!(!store.snapshot()[0].ready);
}

#[test]
fn denied_index_growth_releases_entries_without_losing_published_bytes() {
    let root = tempfile::tempdir().unwrap();
    let dir = Directory::open(root.path(), 16, Duration::from_secs(300)).unwrap();
    let recovery = Recovery::new();
    recovery.run_if([&dir], || true).unwrap();
    for slot in [0, 1] {
        let fill = dir.reserve(key(slot), 4).unwrap();
        assert!(fill.write(0, b"data"));
        if slot == 1 {
            assert_eq!(dir.snapshot().entries, 1);
            dir.deny_next_growth();
        }
        fill.complete(0..4);
    }
    let suspended = dir.snapshot();
    assert_eq!((suspended.entries, suspended.index_capacity), (0, 0));
    assert_eq!((suspended.used, suspended.reserved), (8, 0));
    assert_eq!(suspended.fill_failures, 1);
    assert!(!suspended.ready);
    assert!(dir.reserve(key(2), 4).is_none());
    dir.deny_next_growth();
    assert_eq!(
        recovery.run_if([&dir], || true).unwrap_err().kind(),
        std::io::ErrorKind::OutOfMemory
    );
    assert!(!dir.ready());
    recovery.run_if([&dir], || true).unwrap();
    assert_eq!(dir.snapshot().entries, 2);
    for slot in [0, 1] {
        let mut bytes = [0; 4];
        assert!(dir.read(key(slot), 4, 0, &mut bytes));
        assert_eq!(&bytes, b"data");
    }
}
