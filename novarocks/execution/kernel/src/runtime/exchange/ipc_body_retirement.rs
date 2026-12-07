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
//! Registers a decoder's original IPC body only at its final physical owner.
//! Arrow slices preserve this custodian even after the decoder exits.

use arrow::buffer::{Buffer, MutableBuffer};
use novarocks_memory::attribution::ATTRIBUTION_THRESHOLD_BYTES;
use novarocks_type_contract::owned_resources::layout::{LayoutResourceError, arc_layout};
use std::alloc::Layout;
use std::sync::Arc;

use crate::runtime::kernel_memory::{KernelBackingSettlement, ReadyKernelMemory};
use crate::runtime::work_backing_retirement::WorkBackingRetirementPublisher;

#[derive(Clone, Copy)]
pub(super) struct IpcBodyRetirement<'a> {
    pub(super) publisher: &'a WorkBackingRetirementPublisher,
    pub(super) funded: Option<&'a ReadyKernelMemory>,
}

struct IpcBodyBacking {
    original: Option<Buffer>,
    publisher: WorkBackingRetirementPublisher,
    settlement: Option<KernelBackingSettlement>,
}

// The owned immutable buffer and the original settlement remain valid if
// a caller unwinds. No mutation or work result is recovered on this path.
impl std::panic::RefUnwindSafe for IpcBodyBacking {}

impl Drop for IpcBodyBacking {
    fn drop(&mut self) {
        // A suspended split writer may retain its stock after these bytes
        // leave. In that case it still has the original future obligations.
        let release = self
            .settlement
            .as_ref()
            .is_none_or(KernelBackingSettlement::producer_stopped)
            .then(|| self.publisher.begin());
        drop(self.original.take());
        drop(self.settlement.take());
        drop(release);
    }
}

pub(super) fn retirement_header_layout() -> Result<Layout, LayoutResourceError> {
    arc_layout(Layout::new::<IpcBodyBacking>())
}

impl IpcBodyRetirement<'_> {
    pub(super) fn for_capacity(self, capacity: usize) -> Option<Self> {
        (capacity >= ATTRIBUTION_THRESHOLD_BYTES).then_some(self)
    }

    pub(super) fn retain(self, mut body: MutableBuffer) -> Buffer {
        let length = body.len();
        let capacity = body.capacity();
        // The original aligned copy reserved this capacity. Initialize only
        // its spare right padding and preserve the exact logical IPC length.
        body.resize(capacity, 0);
        let original: Buffer = body.into();
        let pointer = original.data_ptr();
        let custody = Arc::new(IpcBodyBacking {
            original: Some(original),
            publisher: self.publisher.clone(),
            settlement: self.funded.map(ReadyKernelMemory::backing_settlement),
        });
        // SAFETY: custody owns exactly this immutable, initialized extent.
        // Slices share the same original allocation and destructor.
        unsafe { Buffer::from_custom_allocation(pointer, capacity, custody) }
            .slice_with_length(0, length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::observable::Observable;
    use crate::runtime::work_backing_retirement::WorkBackingRetirements;
    use std::ptr::NonNull;

    struct Original {
        bytes: [u8; 1024],
        retirements: Arc<WorkBackingRetirements>,
        consumer: Arc<Observable>,
    }

    // The probe owns immutable bytes and does not resume after a failed assertion.
    impl std::panic::RefUnwindSafe for Original {}

    impl Drop for Original {
        fn drop(&mut self) {
            assert!(self.retirements.wait(&self.consumer));
        }
    }

    #[test]
    fn only_the_final_ipc_body_alias_registers_and_finishes_the_release() {
        let retirements = Arc::new(WorkBackingRetirements::default());
        let consumer = Arc::new(Observable::new());
        let original = Arc::new(Original {
            bytes: [19; 1024],
            retirements: retirements.clone(),
            consumer: consumer.clone(),
        });
        let length = original.bytes.len();
        let pointer = NonNull::new(original.bytes.as_ptr().cast_mut()).unwrap();
        // SAFETY: both custodians own the exact same initialized extent.
        let original = unsafe { Buffer::from_custom_allocation(pointer, length, original) };
        let custodian = Arc::new(IpcBodyBacking {
            original: Some(original),
            publisher: WorkBackingRetirementPublisher::new(retirements.clone(), None),
            settlement: None,
        });
        // SAFETY: the custodian retains the original allocation without moving it.
        let visible = unsafe { Buffer::from_custom_allocation(pointer, length, custodian) };
        let first = visible.slice_with_length(3, 64);
        let last = visible.slice_with_length(9, 38);
        let generation = consumer.generation();
        drop(visible);
        drop(first);
        assert_eq!(last.as_slice(), &[19; 38]);
        assert!(!retirements.is_active());
        assert_eq!(consumer.generation(), generation);
        std::thread::spawn(move || drop(last)).join().unwrap();
        assert!(!retirements.is_active());
        assert_eq!(consumer.generation(), generation + 1);
    }
}
