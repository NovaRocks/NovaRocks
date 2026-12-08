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

//! The original encoded allocation and its accounting travel with all byte aliases.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;

use crate::runtime::mem_tracker::{MemTracker, TrackedBytes};
use crate::runtime::observable::Observable;

/// The send threshold and retained bytes for one frozen output backpressure domain.
pub(crate) struct ExchangeSendBuffer {
    limit: usize,
    retained: AtomicUsize,
    process_retained: Arc<AtomicUsize>,
    observable: Observable,
}

impl ExchangeSendBuffer {
    pub(crate) fn new(limit: usize, process_retained: Arc<AtomicUsize>) -> Self {
        Self {
            limit,
            retained: AtomicUsize::new(0),
            process_retained,
            observable: Observable::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> (usize, usize) {
        (self.retained.load(Ordering::Acquire), self.limit)
    }

    pub(crate) fn can_start_publication(&self) -> bool {
        self.retained.load(Ordering::Acquire) < self.limit
    }

    pub(crate) fn observable(&self) -> &Observable {
        &self.observable
    }

    fn retain(self: &Arc<Self>, bytes: usize) -> Option<Arc<SendBufferObligation>> {
        self.retained
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |retained| {
                retained.checked_add(bytes)
            })
            .ok()?;
        self.process_retained.fetch_add(bytes, Ordering::Relaxed);
        Some(Arc::new(SendBufferObligation {
            buffer: self.clone(),
            bytes,
        }))
    }
}

/// One allocation's pending publication and custody obligations. Its RPC byte
/// aliases keep the original Work accounting, without extending this charge.
pub(super) struct SendBufferObligation {
    buffer: Arc<ExchangeSendBuffer>,
    bytes: usize,
}

impl Drop for SendBufferObligation {
    fn drop(&mut self) {
        let previous = self.buffer.retained.fetch_sub(self.bytes, Ordering::AcqRel);
        self.buffer
            .process_retained
            .fetch_sub(self.bytes, Ordering::Relaxed);
        if previous >= self.buffer.limit && previous - self.bytes < self.buffer.limit {
            self.buffer.observable.notify_observers();
        }
    }
}

/// One driver-owned publication. Cloning its bytes neither copies the encoded
/// allocation nor creates another accounting charge. RPC request aliases
/// retain the same backing owner after local custody or Task cancellation.
pub(crate) struct ExchangeRetainedPayload {
    bytes: Bytes,
    capacity: usize,
    accounting: Arc<Mutex<Option<TrackedBytes>>>,
    send_buffer: Option<Arc<SendBufferObligation>>,
}

struct EncodedBacking {
    // Drop the physical allocation before releasing its accounting holder.
    storage: Vec<u8>,
    _accounting: Arc<Mutex<Option<TrackedBytes>>>,
}

impl AsRef<[u8]> for EncodedBacking {
    fn as_ref(&self) -> &[u8] {
        &self.storage
    }
}

impl ExchangeRetainedPayload {
    pub(crate) fn new(storage: Vec<u8>, accounting: Option<TrackedBytes>) -> Self {
        let capacity = storage.capacity();
        let accounting = Arc::new(Mutex::new(accounting));
        let bytes = Bytes::from_owner(EncodedBacking {
            storage,
            _accounting: Arc::clone(&accounting),
        });
        Self {
            bytes,
            capacity,
            accounting,
            send_buffer: None,
        }
    }

    pub(crate) fn charge_send_buffer(&mut self, buffer: &Arc<ExchangeSendBuffer>) -> bool {
        if let Some(charge) = &self.send_buffer {
            return Arc::ptr_eq(&charge.buffer, buffer);
        }
        self.send_buffer = buffer.retain(self.bytes.len());
        self.send_buffer.is_some()
    }

    pub(super) fn send_buffer_obligation(&self) -> Option<Arc<SendBufferObligation>> {
        self.send_buffer.clone()
    }

    pub(crate) fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub(crate) fn transfer_to(&self, tracker: Arc<MemTracker>) {
        let mut accounting = self
            .accounting
            .lock()
            .expect("exchange backing accounting lock");
        match accounting.as_mut() {
            Some(accounting) => accounting.transfer_to(tracker),
            None => *accounting = Some(TrackedBytes::new(self.capacity, tracker)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_allocation_charge_survives_custody_and_every_actual_rpc_alias() {
        let pending = MemTracker::new_root("PendingPayloads");
        let retained = MemTracker::new_root("SendQueuePayloads");
        let mut storage = Vec::with_capacity(128);
        storage.extend_from_slice(b"original wire bytes");
        let pointer = storage.as_ptr();
        let capacity = storage.capacity();
        let payload = ExchangeRetainedPayload::new(
            storage,
            Some(TrackedBytes::new(capacity, pending.clone())),
        );
        assert_eq!(payload.bytes().as_ptr(), pointer);
        assert_eq!(pending.current(), capacity as i64);
        let rpc = payload.bytes().clone();
        let replay = rpc.clone();
        payload.transfer_to(retained.clone());
        assert_eq!(pending.current(), 0);
        assert_eq!(retained.current(), capacity as i64);
        // The sender/driver can release custody while real RPC aliases live.
        drop(payload);
        assert_eq!(rpc.as_ref(), b"original wire bytes");
        assert_eq!(retained.current(), capacity as i64);
        drop(rpc);
        assert_eq!(retained.current(), capacity as i64);
        drop(replay);
        assert_eq!(retained.current(), 0);
        assert_eq!(retained.allocated(), retained.deallocated());
    }

    #[test]
    fn late_binding_and_repeated_transfer_keep_one_charge_for_the_same_backing() {
        let first = MemTracker::new_root("First");
        let second = MemTracker::new_root("Second");
        let mut storage = Vec::with_capacity(64);
        storage.extend_from_slice(b"same backing");
        let capacity = storage.capacity();
        let payload = ExchangeRetainedPayload::new(storage, None);
        let rpc = payload.bytes().clone();
        payload.transfer_to(first.clone());
        payload.transfer_to(first.clone());
        assert_eq!(first.current(), capacity as i64);
        assert_eq!(first.allocated(), capacity as i64);
        payload.transfer_to(second.clone());
        assert_eq!(first.current(), 0);
        assert_eq!(second.current(), capacity as i64);
        drop(payload);
        assert_eq!(second.current(), capacity as i64);
        drop(rpc);
        assert_eq!(second.current(), 0);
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
            let mut payload = ExchangeRetainedPayload::new(vec![0; size * KIB], None);
            assert!(payload.charge_send_buffer(&buffer));
            assert!(payload.charge_send_buffer(&buffer));
            payload
        };
        let first = publish(3);
        let second = publish(1);
        let third = publish(4);
        assert!(buffer.can_start_publication());
        let fourth = publish(5);
        let first_custody = first.send_buffer_obligation().unwrap();
        let first_rpc = first.bytes().clone();
        assert_eq!(buffer.snapshot(), (13 * KIB, 10 * KIB));
        assert_eq!(process_retained.load(Ordering::Acquire), 13 * KIB);
        assert!(!buffer.can_start_publication());
        drop(first);
        assert_eq!(buffer.snapshot(), (13 * KIB, 10 * KIB));
        drop(first_custody);
        assert_eq!(buffer.snapshot(), (10 * KIB, 10 * KIB));
        assert!(!buffer.can_start_publication());
        assert_eq!(wakes.load(Ordering::Relaxed), 0);
        drop(second);
        assert_eq!(buffer.snapshot(), (9 * KIB, 10 * KIB));
        assert!(buffer.can_start_publication());
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(first_rpc.len(), 3 * KIB);
        drop((third, fourth, first_rpc));
        assert_eq!(buffer.snapshot(), (0, 10 * KIB));
        assert_eq!(process_retained.load(Ordering::Acquire), 0);
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
    }
}
