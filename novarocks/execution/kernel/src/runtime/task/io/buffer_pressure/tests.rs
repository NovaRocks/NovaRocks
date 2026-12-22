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

//! Inspect private Task registrations and dispatch synchronously to control
//! which notification can possibly have woken the receiver.

use super::*;
use crate::runtime::execution_runtime::{component_worker_runtime, test_execution_function_set};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer};
use std::sync::atomic::{AtomicUsize, Ordering};

const MIB: u64 = 1 << 20;

#[test]
fn concurrent_publications_wake_only_on_crossing_the_same_watermark() {
    let buffer = BufferPressure::new(10);
    let retained = AtomicUsize::new(3);
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        for bytes in [7, 12] {
            let (start, retained) = (&start, &retained);
            s.spawn(move || {
                assert!(buffer.writable(retained.load(Ordering::Acquire)));
                start.wait();
                retained.fetch_add(bytes, Ordering::AcqRel);
            });
        }
    });
    assert_eq!(retained.into_inner(), 22);
    assert!(!buffer.reopened(22, 10));
    assert!(!buffer.reopened(10, 10));
    assert!(buffer.reopened(10, 3));
    assert!(!buffer.reopened(3, 0));
}

#[test]
fn intake_requires_both_recoveries_but_continuations_need_only_their_buffer() {
    let (runtime, manager, pump) = component_worker_runtime(test_execution_function_set());
    let query = manager
        .open_query(ExternalRef::new(37, 99), Some(8 * MIB))
        .unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let pool = query.pool();
    let node = runtime.node_memory();
    let buffer = BufferPressure::new(8);
    let wakes = Arc::new(AtomicUsize::new(0));
    let register = || {
        let wakes = wakes.clone();
        TaskInputWait::subscribe(node, &task, move || {
            wakes.fetch_add(1, Ordering::Relaxed);
        })
    };
    let mut held = task.growth();
    held.set_bytes(MIB).unwrap();
    pool.publish_capacity_bytes(MIB);
    let first = register().unwrap();
    assert!(buffer.reopened(8, 7));
    assert!(buffer.writable(7));
    assert!(task.is_task_restricted());
    assert_eq!(wakes.load(Ordering::Relaxed), 0);
    pool.publish_capacity_bytes(MIB + 1);
    pump.dispatch();
    assert_eq!(wakes.load(Ordering::Relaxed), 1);
    drop(first);
    assert!(register().is_none());

    pool.publish_capacity_bytes(MIB);
    let second = register().unwrap();
    pool.publish_capacity_bytes(MIB + 1);
    pump.dispatch();
    assert_eq!(wakes.load(Ordering::Relaxed), 2);
    assert!(!buffer.writable(8));
    // Another producer consumed the last byte before the resumed poll.
    pool.publish_capacity_bytes(MIB);
    assert!(register().is_some());
    drop(second);
    pool.publish_capacity_bytes(MIB + 1);
    pump.dispatch();
    assert_eq!(wakes.load(Ordering::Relaxed), 2);
    assert!(register().is_none());
    // Refund before the receiver has subscribed to its Task.
    pool.publish_capacity_bytes(MIB);
    let pending = node.restrict_task(&task).unwrap();
    held.set_bytes(MIB - 1).unwrap();
    pump.dispatch();
    assert!(TaskInputWait::attach(pending, &task, || panic!("stale wait")).is_none());
    runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn peer_recovery_does_not_wake_an_unrelated_buffer() {
    let (runtime, manager, pump) = component_worker_runtime(test_execution_function_set());
    let query = manager
        .open_query(ExternalRef::new(37, 100), Some(8 * MIB))
        .unwrap();
    let first = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let second = first.open_peer(MemoryConsumer::Stage(2)).unwrap();
    let mut held = first.growth();
    let mut peer = second.growth();
    held.set_bytes(MIB).unwrap();
    peer.set_bytes(MIB).unwrap();
    query.pool().publish_capacity_bytes(MIB);
    let node = runtime.node_memory();
    let _original = TaskInputWait::subscribe(node, &first, || panic!("unrelated wake")).unwrap();
    for _ in 0..4 {
        let wakes = Arc::new(AtomicUsize::new(0));
        let observed = wakes.clone();
        let _wait = TaskInputWait::subscribe(node, &second, move || {
            observed.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
        peer.set_bytes(MIB - 1).unwrap();
        pump.dispatch();
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert!(query.pool().is_full());
        assert!(first.is_task_restricted());
        peer.set_bytes(MIB).unwrap();
    }
    runtime.shutdown_driver_execution().unwrap();
}
