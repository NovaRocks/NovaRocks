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

//! Inspect the original slot and worker lifetimes. The public result alone
//! cannot distinguish abandonment of the wait from actual computation exit.
use super::*;
use futures::FutureExt;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn dropping_a_waiter_does_not_submit_or_release_the_running_worker() {
    let pool = ComputePool::new(1).unwrap();
    let (started, running) = oneshot::channel();
    let (finish, wait) = mpsc::channel();
    let mut request = Box::pin(pool.run(move || {
        started.send(()).unwrap();
        wait.recv().unwrap();
    }));
    assert!(request.as_mut().now_or_never().is_none());
    running.await.unwrap();
    drop(request);
    assert_eq!(pool.slots.available_permits(), 0);

    let invoked = Arc::new(AtomicBool::new(false));
    let observed = invoked.clone();
    assert!(
        pool.run(move || observed.store(true, Ordering::Release))
            .now_or_never()
            .is_none()
    );

    // Other roles have independent CPU positions, including during shutdown.
    let other = ComputePool::new(1).unwrap();
    assert_eq!(other.run(|| 17).await, Ok(17));
    other.shutdown().await;
    assert_eq!(other.live.len(), 0);

    let mut blocked = Box::pin(pool.run(|| 1));
    assert!(blocked.as_mut().now_or_never().is_none());
    let mut closing = Box::pin(pool.shutdown());
    assert!(closing.as_mut().now_or_never().is_none());
    assert_eq!(blocked.await, Err(AuthenticationError::Unavailable));
    assert_eq!(pool.live.len(), 1);
    finish.send(()).unwrap();
    closing.await;
    assert_eq!(pool.live.len(), 0);
    assert!(pool.workers.lock().unwrap().is_empty());
    assert!(!invoked.load(Ordering::Acquire));
    assert_eq!(pool.run(|| 3).await, Err(AuthenticationError::Unavailable));
}

#[tokio::test]
async fn dropped_reply_before_worker_pickup_prevents_computation() {
    // Interpose at the private handoff, after the slot has been acquired.
    let pool = ComputePool::new(1).unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    let original = pool.sender.lock().unwrap().replace(sender);
    let invoked = Arc::new(AtomicBool::new(false));
    let observed = invoked.clone();
    let mut request = Box::pin(pool.run(move || observed.store(true, Ordering::Release)));
    assert!(request.as_mut().now_or_never().is_none());
    assert_eq!(pool.slots.available_permits(), 0);
    drop(request);
    receiver.try_recv().unwrap()();
    assert!(!invoked.load(Ordering::Acquire));
    assert_eq!(pool.slots.available_permits(), 1);
    drop(original);
    pool.shutdown().await;
}

#[tokio::test]
async fn failed_computation_does_not_consume_the_worker() {
    let pool = ComputePool::new(1).unwrap();
    assert_eq!(
        pool.run::<()>(|| panic!("test computation failed")).await,
        Err(AuthenticationError::Unavailable)
    );
    assert_eq!(pool.run(|| 9).await, Ok(9));
    pool.shutdown().await;
    assert!(pool.workers.lock().unwrap().is_empty());
}
