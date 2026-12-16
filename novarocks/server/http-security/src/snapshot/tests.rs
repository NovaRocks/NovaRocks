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

// Observe the private publication point and two waiters on one file generation.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn cancelling_the_initiator_does_not_abandon_the_shared_read() {
    let (release, wait) = std::sync::mpsc::channel();
    let wait = Mutex::new(wait);
    let reads = Arc::new(AtomicUsize::new(0));
    let count = reads.clone();
    let snapshot = Snapshot::prepare(Duration::ZERO, move || {
        let n = count.fetch_add(1, Ordering::SeqCst);
        if n == 1 {
            wait.lock().unwrap().recv().unwrap();
        }
        Ok(n)
    })
    .unwrap();
    let files = FileTasks::new();
    let mut second = Box::pin(snapshot.current(&files));
    {
        let mut first = Box::pin(snapshot.current(&files));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
    }
    release.send(()).unwrap();
    assert_eq!(*second.await.unwrap(), 1);
    files.shutdown().await;
    assert_eq!(reads.load(Ordering::SeqCst), 2);
}
