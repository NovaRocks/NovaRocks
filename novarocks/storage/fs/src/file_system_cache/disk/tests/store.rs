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

//! Observe private file identity, ownership of pending space, and publication
//! across independent source callbacks. A source fallback would mask defects
//! in all three properties at the public reader boundary.

use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, UNIX_EPOCH};

use tempfile::{TempDir, tempdir};

use super::super::PageKey;
use super::super::store::Directory;

fn key(byte: u8) -> PageKey {
    PageKey {
        digest: [byte; 32],
        persistent: true,
    }
}

fn open(capacity: u64) -> (TempDir, Arc<Directory>) {
    let root = tempdir().unwrap();
    let directory = Directory::open(root.path(), capacity, Duration::from_secs(600)).unwrap();
    assert!(directory.recover_while(|| true).unwrap());
    (root, directory)
}

fn files(root: &TempDir, ext: &str) -> Vec<PathBuf> {
    fs::read_dir(root.path().join(".novarocks-pages-v1"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == ext))
        .collect()
}

fn save(directory: &Arc<Directory>, byte: u8, data: &[u8]) {
    let fill = directory.reserve(key(byte), data.len()).unwrap();
    assert!(fill.write(0, data));
    fill.complete(0..data.len());
    assert!(directory.contains(key(byte)));
}

#[test]
fn out_of_order_writes_wait_for_the_last_source_confirmation() {
    let (root, directory) = open(10);
    let fill = directory.reserve(key(1), 10).unwrap();
    let other = fill.clone();
    assert!(fill.write(4, b"ef"));
    assert!(other.write(0, b"abc"));
    assert!(fill.write(6, b"ghij"));
    fill.complete(4..10);
    assert!(other.write(3, b"d"));
    assert!(!directory.read(key(1), 10, 0, &mut [0; 10]));
    assert!(files(&root, "page").is_empty());
    assert_eq!(directory.snapshot().reserved, 10);
    assert!(directory.reserve(key(2), 1).is_none());
    other.complete(0..4);
    assert_eq!(files(&root, "page").len(), 1);
    assert!(files(&root, "tmp").is_empty());
    assert_eq!(directory.snapshot().reserved, 0);
    assert_eq!(directory.snapshot().used, 10);
    let mut target = [0; 5];
    assert!(directory.read(key(1), 10, 3, &mut target));
    assert_eq!(&target, b"defgh");
}

#[test]
fn cancelled_and_incomplete_pages_never_publish() {
    let (root, directory) = open(5);
    let fill = directory.reserve(key(1), 5).unwrap();
    assert!(fill.write(0, b"abcde"));
    fill.complete(0..3);
    drop(fill);
    assert_eq!(directory.snapshot().reserved, 5);
    directory.reap();
    assert_eq!(directory.snapshot().reserved, 0);
    let fill = directory.reserve(key(1), 5).unwrap();
    assert!(fill.write(2, b"cde"));
    fill.complete(0..5);
    assert!(!directory.contains(key(1)));
    assert!(files(&root, "page").is_empty());
    assert!(files(&root, "tmp").is_empty());
    assert_eq!(directory.snapshot().fill_failures, 1);
}

#[test]
fn competing_publishers_clean_only_their_own_files() {
    let (root, directory) = open(12);
    let late = directory.reserve(key(1), 4).unwrap();
    let cancelled = directory.reserve(key(1), 4).unwrap();
    assert!(late.write(0, b"ab"));
    let winner = directory.reserve(key(1), 4).unwrap();
    assert!(winner.write(0, b"abcd"));
    winner.complete(0..4);
    let visible = files(&root, "page");
    assert_eq!(visible.len(), 1);
    cancelled.abort();
    assert!(late.write(2, b"cd"));
    late.complete(0..4);
    assert_eq!(files(&root, "page"), visible);
    assert!(files(&root, "tmp").is_empty());
    assert_eq!(directory.snapshot().used, 4);
    assert_eq!(directory.snapshot().reserved, 0);
    assert!(directory.read(key(1), 4, 0, &mut [0; 4]));
}

#[test]
fn corrupted_body_outside_the_slice_short_page_and_wrong_key_are_misses() {
    let (root, directory) = open(8);
    save(&directory, 1, b"abcd");
    let file = files(&root, "page").pop().unwrap();
    File::options()
        .write(true)
        .open(file)
        .unwrap()
        .write_all(b"X")
        .unwrap();
    assert!(!directory.read(key(1), 4, 2, &mut [0; 2]));
    assert_eq!(directory.snapshot().used, 0);

    save(&directory, 1, b"abcd");
    let file = files(&root, "page").pop().unwrap();
    let original = fs::read(&file).unwrap();
    fs::write(&file, &original[..3]).unwrap();
    assert!(!directory.read(key(1), 4, 0, &mut [0; 4]));

    save(&directory, 2, b"efgh");
    let file = files(&root, "page").pop().unwrap();
    fs::write(file, original).unwrap();
    assert!(!directory.read(key(2), 4, 0, &mut [0; 4]));

    save(&directory, 1, b"abcd");
    let path = files(&root, "page").pop().unwrap();
    let mut file = File::options().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(4)).unwrap();
    file.write_all(b"?").unwrap();
    assert!(!directory.read(key(1), 4, 0, &mut [0; 4]));
    assert_eq!(directory.snapshot().entries, 0);
}

#[test]
fn failed_unlink_keeps_the_old_bytes_charged() {
    let (root, directory) = open(4);
    save(&directory, 1, b"abcd");
    let path = files(&root, "page").pop().unwrap();
    // A directory at the old name reliably rejects remove_file even as root.
    fs::rename(&path, path.with_extension("unreachable")).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(directory.reserve(key(2), 1).is_none());
    assert!(!directory.contains(key(1)));
    assert_eq!(directory.snapshot().used, 4);
    assert_eq!(directory.snapshot().entries, 0);
}

#[test]
fn failed_write_and_failed_publish_release_only_the_affected_reservations() {
    let (root, directory) = open(8);
    let fill = directory.reserve(key(1), 4).unwrap();
    #[cfg(target_os = "linux")]
    let destination = File::options().write(true).open("/dev/full").unwrap();
    #[cfg(not(target_os = "linux"))]
    let destination = File::open(files(&root, "tmp").pop().unwrap()).unwrap();
    fill.replace_destination(destination);
    assert!(!fill.write(0, b"abcd"));
    fill.complete(0..4);
    assert_eq!(directory.snapshot().reserved, 0);

    let next = directory.reserve(key(1), 4).unwrap();
    let conflict = files(&root, "tmp").pop().unwrap().with_extension("page");
    fs::write(&conflict, b"unrelated").unwrap();
    assert!(next.write(0, b"abcd"));
    next.complete(0..4);
    assert_eq!(fs::read(conflict).unwrap(), b"unrelated");
    assert!(!directory.contains(key(1)));
    assert_eq!(directory.snapshot().fill_failures, 2);
    assert_eq!(directory.snapshot().used, 0);
    assert_eq!(directory.snapshot().reserved, 0);
    assert!(files(&root, "tmp").is_empty());
}

#[test]
fn expired_page_precedes_the_least_recently_read_live_page() {
    let root = tempdir().unwrap();
    let clock = Arc::new(AtomicU64::new(0));
    let ticks = clock.clone();
    let directory = Directory::with_clock(root.path(), 8, Duration::from_secs(10), move || {
        UNIX_EPOCH + Duration::from_secs(ticks.load(Ordering::Relaxed))
    })
    .unwrap();
    assert!(directory.recover_while(|| true).unwrap());
    save(&directory, 1, b"abcd");
    clock.store(8, Ordering::Relaxed);
    save(&directory, 2, b"efgh");
    assert!(directory.read(key(1), 4, 0, &mut [0; 4]));
    clock.store(10, Ordering::Relaxed);
    save(&directory, 3, b"ijk");
    assert!(!directory.contains(key(1)));
    assert!(directory.read(key(2), 4, 0, &mut [0; 4]));
    save(&directory, 4, b"lmno");
    assert!(!directory.contains(key(3)));
    assert!(directory.contains(key(2)));
    assert_eq!(directory.snapshot().used, 8);
    assert_eq!(directory.snapshot().evictions, 2);
}

#[test]
fn stopped_and_shrunken_indexes_ignore_late_publishers() {
    let (root, directory) = open(12);
    save(&directory, 1, b"abcd");
    let old = directory.reserve(key(2), 4).unwrap();
    assert!(old.write(0, b"abcd"));
    directory.shrink();
    assert_eq!(directory.snapshot().used, 4);
    assert_eq!(directory.snapshot().reserved, 4);
    assert_eq!(directory.snapshot().index_capacity, 0);
    assert!(directory.recover_while(|| true).unwrap());
    save(&directory, 2, b"abcd");
    old.complete(0..4);
    assert!(directory.contains(key(2)));
    assert_eq!(directory.snapshot().used, 8);
    let late = directory.reserve(key(3), 4).unwrap();
    assert!(late.write(0, b"wxyz"));
    directory.stop();
    late.complete(0..4);
    assert_eq!(files(&root, "page").len(), 2);
    assert_eq!(directory.snapshot().entries, 0);
    assert!(!directory.recover_while(|| true).unwrap());
    assert!(!directory.ready());
}

#[test]
fn stale_reader_cannot_remove_a_replacement_for_the_same_key() {
    let root = tempdir().unwrap();
    let pause = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(2));
    let arm = pause.clone();
    let gate = barrier.clone();
    let directory = Directory::with_clock(root.path(), 4, Duration::from_secs(10), move || {
        // The reader has selected the old identity but has not opened it yet.
        if arm.swap(false, Ordering::SeqCst) {
            gate.wait();
            gate.wait();
        }
        UNIX_EPOCH
    })
    .unwrap();
    assert!(directory.recover_while(|| true).unwrap());
    save(&directory, 1, b"abcd");
    std::thread::scope(|scope| {
        pause.store(true, Ordering::SeqCst);
        let old = scope.spawn(|| directory.read(key(1), 4, 0, &mut [0; 4]));
        barrier.wait();
        save(&directory, 2, b"efgh");
        save(&directory, 1, b"abcd");
        barrier.wait();
        assert!(!old.join().unwrap());
    });
    let mut target = [0; 4];
    assert!(directory.read(key(1), 4, 0, &mut target));
    assert_eq!(&target, b"abcd");
    assert_eq!(directory.snapshot().used, 4);
}
