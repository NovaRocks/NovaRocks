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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;

use super::buffer_pressure::BufferPressure;
use crate::runtime::observable::Observable;

#[cfg(novarocks_dev_controls)]
struct PressureObservation {
    observer: Arc<dyn crate::runtime::exchange::TestEventObserver>,
    // The first bound stream identifies this shared output across its drivers,
    // including other streams in a coupled multicast or writer router.
    stream: novarocks_execution_types::ExchangeStreamIdentity,
}

/// The send threshold and retained bytes for one frozen output backpressure domain.
pub(crate) struct ExchangeSendBuffer {
    pressure: BufferPressure,
    #[cfg(novarocks_dev_controls)]
    observation: std::sync::OnceLock<PressureObservation>,
    retained: AtomicUsize,
    process_retained: Arc<AtomicUsize>,
    observable: Observable,
}

impl crate::runtime::task_measurements::OutputBuffer for ExchangeSendBuffer {
    fn buffered_bytes(&self) -> u64 {
        self.snapshot().0 as u64
    }
}

impl ExchangeSendBuffer {
    pub(crate) fn new(limit: usize, process_retained: Arc<AtomicUsize>) -> Self {
        Self {
            pressure: BufferPressure::new(limit),
            #[cfg(novarocks_dev_controls)]
            observation: std::sync::OnceLock::new(),
            retained: AtomicUsize::new(0),
            process_retained,
            observable: Observable::new(),
        }
    }

    pub(crate) fn snapshot(&self) -> (usize, usize) {
        (
            self.retained.load(Ordering::Acquire),
            self.pressure.watermark(),
        )
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn bind_observer(
        &self,
        observer: Arc<dyn crate::runtime::exchange::TestEventObserver>,
        stream: novarocks_execution_types::ExchangeStreamIdentity,
    ) {
        self.observation
            .get_or_init(|| PressureObservation { observer, stream });
    }

    #[cfg(novarocks_dev_controls)]
    fn observe(&self, event: &str, retained: usize, driver: Option<i32>) {
        let Some(scope) = self
            .observation
            .get()
            .filter(|scope| scope.observer.is_active())
        else {
            return;
        };
        let stream = scope.stream;
        let source = stream.source();
        let identity = source.task();
        let execution = identity.query_execution_id();
        let key = identity.task_key();
        let dest = stream.destination().task_key();
        let driver = driver
            .map(|id| format!(" driver_id={id}"))
            .unwrap_or_default();
        scope.observer.observe(&format!(
            "{} event={event} execution_id={}:{}:{} stage={} task={} backend={} task_key={:x}:{:x} output={:x}:{:x} node_id={} retained_bytes={retained} watermark_bytes={}{driver}",
            novarocks_observation_markers::EXCHANGE_SEND_PRESSURE,
            execution.query_id().high(), execution.query_id().low(), execution.attempt_id().get(),
            identity.stage_id().get(), identity.task_id().get(), identity.worker_process_id(),
            key.high(), key.low(), dest.high(), dest.low(), stream.destination_node().get(),
            self.pressure.watermark(),
        ));
    }

    pub(crate) fn writable(&self, _driver: i32, _blocked_event: &str) -> bool {
        let retained = self.retained.load(Ordering::Acquire);
        let writable = self.pressure.writable(retained);
        #[cfg(novarocks_dev_controls)]
        if !writable {
            self.observe(_blocked_event, retained, Some(_driver));
        }
        writable
    }

    pub(crate) fn observable(&self) -> &Observable {
        &self.observable
    }

    fn retain(self: &Arc<Self>, bytes: usize) -> Option<Arc<SendBufferCharge>> {
        self.retained
            .try_update(Ordering::AcqRel, Ordering::Acquire, |retained| {
                retained.checked_add(bytes)
            })
            .ok()?;
        self.process_retained.fetch_add(bytes, Ordering::Relaxed);
        Some(Arc::new(SendBufferCharge {
            buffer: self.clone(),
            bytes,
            #[cfg(novarocks_dev_controls)]
            accepted: std::sync::atomic::AtomicBool::new(false),
        }))
    }
}

/// Pending publication and custody share one charge until the last local
/// reference drops. RPC byte aliases retain their own memory accounting.
pub(super) struct SendBufferCharge {
    buffer: Arc<ExchangeSendBuffer>,
    bytes: usize,
    #[cfg(novarocks_dev_controls)]
    accepted: std::sync::atomic::AtomicBool,
}

#[cfg(novarocks_dev_controls)]
impl SendBufferCharge {
    pub(super) fn mark_accepted(&self) {
        self.accepted.store(true, Ordering::Relaxed);
    }
}

impl Drop for SendBufferCharge {
    fn drop(&mut self) {
        let previous = self.buffer.retained.fetch_sub(self.bytes, Ordering::AcqRel);
        self.buffer
            .process_retained
            .fetch_sub(self.bytes, Ordering::Relaxed);
        let remaining = previous - self.bytes;
        if self.buffer.pressure.reopened(previous, remaining) {
            #[cfg(novarocks_dev_controls)]
            self.buffer.observe(
                if self.accepted.load(Ordering::Relaxed) {
                    "released"
                } else {
                    "unpublished"
                },
                remaining,
                None,
            );
            self.buffer.observable.notify_observers();
        }
    }
}

/// One driver-owned publication. Cloning its bytes neither copies the encoded
/// allocation nor creates another accounting charge. RPC request aliases
/// retain the same backing owner after local custody or Task cancellation.
pub(crate) struct ExchangeRetainedPayload {
    bytes: Bytes,
    send_buffer: Option<Arc<SendBufferCharge>>,
}

impl ExchangeRetainedPayload {
    pub(crate) fn new(storage: Vec<u8>) -> Self {
        Self {
            bytes: Bytes::from(storage),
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

    pub(super) fn send_buffer_charge(&self) -> Option<Arc<SendBufferCharge>> {
        self.send_buffer.clone()
    }

    pub(crate) fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

#[cfg(test)]
mod tests;
