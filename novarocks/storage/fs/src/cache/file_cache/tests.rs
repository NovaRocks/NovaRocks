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

//! Inspect private registration, retained key storage and the LRU order.
//! A controlled copy distinguishes contenders from constructors without I/O.

use std::sync::atomic::AtomicUsize;
use std::sync::mpsc;

use super::*;

struct InlineScope;

impl FileCacheScope for InlineScope {
    fn run(&self, step: &mut dyn FnMut()) {
        step();
    }
}

fn cache(capacity: usize) -> Arc<FileCache> {
    FileCache::new(
        NonZeroU64::new(capacity as u64).unwrap(),
        Arc::new(InlineScope),
    )
}

fn key(path: &str, offset: u64) -> Key<'_> {
    Key {
        domain: StorageAccessDomainId::from_bytes([1; 32]),
        path: Cow::Borrowed(path),
        generation: Cow::Owned(FileGeneration::immutable([1; 16], 2)),
        file_size: 1024,
        modification_time: None,
        offset,
        length: 4,
    }
}

fn fill(cache: &FileCache, key: &Key<'_>, bytes: &[u8; 4]) {
    cache.try_fill(key, &FileCancellation::new(), || Some(bytes.to_vec()));
}

#[test]
fn exact_weight_and_borrowed_touches_preserve_one_long_key_and_old_aliases() {
    let path = "x".repeat(2048);
    let first = key(&path, 0);
    let second = key(&path, 4);
    let third = key(&path, 8);
    let weight = size_of::<StoredKey>() + 2048 + 4;
    let cache = cache(2 * weight);
    let cancellation = FileCancellation::new();
    let fill_first = cache.begin_fill(&first).unwrap();
    let stored_path = cache
        .index
        .lock()
        .unwrap()
        .filling
        .get(&first)
        .unwrap()
        .key
        .path
        .as_ptr();
    assert_eq!(cache.indexed_bytes(), 0);
    fill_first.publish(b"aaaa".to_vec(), &cancellation);
    fill(&cache, &second, b"bbbb");
    assert_eq!(cache.indexed_bytes(), 2 * weight as u64);
    let alias = cache.lookup_key(&second).unwrap();
    let first_payload = cache.lookup_key(&first).unwrap();
    assert_eq!(
        cache.lookup_key(&first).unwrap().as_ptr(),
        first_payload.as_ptr()
    );
    assert_eq!(
        cache
            .index
            .lock()
            .unwrap()
            .entries
            .get_key_value(&first)
            .unwrap()
            .0
            .key
            .path
            .as_ptr(),
        stored_path
    );
    cache.try_fill(&second, &cancellation, || panic!("existing entry copied"));
    fill(&cache, &third, b"cccc");
    let index = cache.index.lock().unwrap();
    assert!(!index.entries.contains_key(&second));
    assert_eq!(alias.as_ref(), b"bbbb");
    assert_eq!(index.entries.get(&first).unwrap().bytes.as_ref(), b"aaaa");
    assert_eq!(index.entries.get(&third).unwrap().bytes.as_ref(), b"cccc");
    assert_eq!(cache.indexed_bytes(), 2 * weight as u64);
}

#[test]
fn rejected_candidates_neither_evict_nor_wrap_the_weight() {
    let weight = size_of::<StoredKey>() + 1 + 4;
    let cache = cache(weight);
    let first = key("x", 0);
    let next = key("x", 4);
    fill(&cache, &first, b"abcd");
    assert_eq!(first.weight(usize::MAX), None);
    let cancellation = FileCancellation::new();
    cache.try_fill(&key("xx", 8), &cancellation, || {
        panic!("oversize range copied")
    });
    cache.try_fill(&next, &cancellation, || {
        let mut larger = Vec::with_capacity(8);
        larger.extend_from_slice(b"wxyz");
        Some(larger)
    });
    let index = cache.index.lock().unwrap();
    assert!(index.filling.is_empty());
    assert_eq!(index.entries.len(), 1);
    assert_eq!(index.entries.get(&first).unwrap().bytes.as_ref(), b"abcd");
    assert_eq!(cache.indexed_bytes(), weight as u64);
}

#[test]
fn concurrent_fill_copies_once_and_does_not_wait_on_another_constructor() {
    let cache = cache(1024);
    let target = key("same", 0);
    let copies = AtomicUsize::new(0);
    let (started, wait_started) = mpsc::sync_channel(0);
    let (release, wait_release) = mpsc::channel();
    std::thread::scope(|scope| {
        let worker = &cache;
        let target = &target;
        let copies = &copies;
        scope.spawn(move || {
            worker.try_fill(target, &FileCancellation::new(), || {
                copies.fetch_add(1, Ordering::Relaxed);
                started.send(()).unwrap();
                wait_release.recv().unwrap();
                Some(b"abcd".to_vec())
            });
        });
        wait_started.recv().unwrap();
        // Both requests must finish while the first copy is still paused.
        let (done, completion) = mpsc::channel();
        scope.spawn(move || {
            let private = b"abcd".to_vec();
            worker.try_fill(target, &FileCancellation::new(), || {
                copies.fetch_add(1, Ordering::Relaxed);
                Some(private.clone())
            });
            fill(worker, &key("different", 0), b"wxyz");
            done.send(private).unwrap();
        });
        let result = completion.recv_timeout(std::time::Duration::from_secs(5));
        release.send(()).unwrap();
        assert_eq!(result.unwrap(), b"abcd");
    });
    assert_eq!(copies.load(Ordering::Relaxed), 1);
    let index = cache.index.lock().unwrap();
    assert!(index.filling.is_empty());
    assert_eq!(index.entries.len(), 2);
    assert_eq!(index.entries.get(&target).unwrap().bytes.as_ref(), b"abcd");
}

#[test]
fn abandoned_failed_cancelled_and_expired_fills_can_retry() {
    let cache = cache(1024);
    let target = key("same", 0);
    drop(cache.begin_fill(&target).expect("initial fill"));
    let cancellation = FileCancellation::new();
    cache.try_fill(&target, &cancellation, || None);
    assert!(cache.index.lock().unwrap().filling.is_empty());
    cache.try_fill(&target, &cancellation, || {
        cancellation.cancel();
        Some(b"abcd".to_vec())
    });
    let expired = FileCancellation::new().with_deadline(Some(std::time::Instant::now()));
    cache
        .begin_fill(&target)
        .expect("after cancellation")
        .publish(b"abcd".to_vec(), &expired);
    assert_eq!(cache.indexed_bytes(), 0);
    fill(&cache, &target, b"wxyz");
    let index = cache.index.lock().unwrap();
    assert!(index.filling.is_empty());
    assert_eq!(index.entries.get(&target).unwrap().bytes.as_ref(), b"wxyz");
}
