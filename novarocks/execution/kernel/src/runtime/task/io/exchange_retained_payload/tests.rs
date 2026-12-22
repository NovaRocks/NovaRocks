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

//! Inspect private allocation identity, custody holders and watermark transitions.

use super::*;
#[test]
fn original_allocation_survives_custody_and_every_actual_rpc_alias() {
    let mut storage = Vec::with_capacity(128);
    storage.extend_from_slice(b"original wire bytes");
    let pointer = storage.as_ptr();
    let payload = ExchangeRetainedPayload::new(storage);
    let rpc = payload.bytes().clone();
    let replay = rpc.clone();
    drop(payload);
    assert_eq!(rpc.as_ptr(), pointer);
    drop(rpc);
    assert_eq!(replay.as_ptr(), pointer);
    assert_eq!(&replay[..], b"original wire bytes");
}
#[test]
fn soft_task_threshold_observes_actual_allocations_and_last_custody_holder() {
    const KIB: usize = 1024;
    let process_retained = Arc::new(AtomicUsize::new(0));
    let buffer = Arc::new(ExchangeSendBuffer::new(10 * KIB, process_retained.clone()));
    let wakes = Arc::new(AtomicUsize::new(0));
    let seen = wakes.clone();
    buffer.observable().add_observer(Arc::new(move || {
        seen.fetch_add(1, Ordering::Relaxed);
    }));
    let publish = |size| {
        let mut payload = ExchangeRetainedPayload::new(vec![0; size * KIB]);
        assert!(payload.charge_send_buffer(&buffer));
        assert!(payload.charge_send_buffer(&buffer));
        payload
    };
    let first = publish(3);
    let second = publish(1);
    let third = publish(4);
    assert!(buffer.writable(0, "publication_wait"));
    let fourth = publish(5);
    let first_custody = first.send_buffer_obligation().unwrap();
    let first_rpc = first.bytes().clone();
    assert_eq!(buffer.snapshot(), (13 * KIB, 10 * KIB));
    assert_eq!(process_retained.load(Ordering::Acquire), 13 * KIB);
    assert!(!buffer.writable(0, "publication_wait"));
    drop(first);
    assert_eq!(buffer.snapshot(), (13 * KIB, 10 * KIB));
    drop(first_custody);
    assert_eq!(buffer.snapshot(), (10 * KIB, 10 * KIB));
    assert!(!buffer.writable(0, "publication_wait"));
    assert_eq!(wakes.load(Ordering::Relaxed), 0);
    drop(second);
    assert_eq!(buffer.snapshot(), (9 * KIB, 10 * KIB));
    assert!(buffer.writable(0, "publication_wait"));
    assert_eq!(wakes.load(Ordering::Relaxed), 1);
    assert_eq!(first_rpc.len(), 3 * KIB);
    drop((third, fourth, first_rpc));
    assert_eq!(buffer.snapshot(), (0, 10 * KIB));
    assert_eq!(process_retained.load(Ordering::Acquire), 0);
    assert_eq!(wakes.load(Ordering::Relaxed), 1);
}
