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

use crate::{
    AggregateStateAllocator, KernelFailure,
    kernel_control::{internal, invalid},
    opaque_memory::{OpaqueAllocationHost, OpaqueReservation, OpaqueRetainedCharge},
};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{Arc, Mutex},
};

/// Retain the original result custody while Work covers each opaque
/// construction request. Ready buffers enter the original delivery accounting
/// and can survive the executing Work.
pub struct JsonPathOutputHost {
    original: Arc<dyn AggregateStateAllocator>,
    construction: Arc<dyn AggregateStateAllocator>,
    building: Mutex<Option<Construction>>,
    _original_header: OpaqueReservation,
}

struct Construction {
    bytes: usize,
    _header: OpaqueReservation,
}

impl JsonPathOutputHost {
    pub fn try_new(
        original: &Arc<dyn AggregateStateAllocator>,
        construction: &Arc<dyn AggregateStateAllocator>,
    ) -> Result<Arc<Self>, KernelFailure> {
        if original.opaque_allocation_host().is_none() {
            return Err(invalid(
                "SQL/JSON output requires both original allocation owners",
            ));
        }
        use novarocks_type_contract::owned_resources::layout::arc_layout;
        let charge = OpaqueRetainedCharge::try_new(Arc::clone(construction))?;
        let bytes = arc_layout(Layout::new::<Self>())
            .map_err(KernelFailure::from_domain)?
            .size()
            .checked_add(crate::aggregate_helper_memory::private_mutex_backing_bytes()?)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let header = charge.reserve_operation(bytes)?;
        let original_header =
            OpaqueRetainedCharge::try_new(Arc::clone(original))?.reserve_operation(bytes)?;
        let host = Arc::new(Self {
            original: Arc::clone(original),
            construction: Arc::clone(construction),
            building: Mutex::new(Some(Construction {
                bytes: 0,
                _header: header,
            })),
            _original_header: original_header,
        });
        drop(
            host.building
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
        );
        Ok(host)
    }

    fn original(&self) -> &dyn OpaqueAllocationHost {
        self.original
            .opaque_allocation_host()
            .expect("checked output host")
    }

    fn construction(&self) -> &dyn OpaqueAllocationHost {
        self.construction
            .opaque_allocation_host()
            .expect("checked construction host")
    }

    pub fn finish_construction(&self) {
        let mut building = self
            .building
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(construction) = building.take() {
            self.construction().release_opaque(construction.bytes);
        }
    }
}

impl OpaqueAllocationHost for JsonPathOutputHost {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        let mut building = self
            .building
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let current = building
            .as_mut()
            .ok_or_else(|| internal("SQL/JSON output was already published"))?;
        let total = current
            .bytes
            .checked_add(bytes)
            .ok_or(KernelFailure::ResourceExhausted)?;
        self.construction().reserve_opaque(bytes)?;
        if let Err(error) = self.original().reserve_opaque(bytes) {
            self.construction().release_opaque(bytes);
            return Err(error);
        }
        current.bytes = total;
        Ok(())
    }

    fn release_opaque(&self, bytes: usize) {
        let mut building = self
            .building
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(current) = building.as_mut() {
            current.bytes = current
                .bytes
                .checked_sub(bytes)
                .expect("exact SQL/JSON construction refund");
            self.construction().release_opaque(bytes);
        }
        self.original().release_opaque(bytes);
    }
}

impl AggregateStateAllocator for JsonPathOutputHost {
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        self.construction.allocate(layout)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: the block and layout return to their exact original host.
        unsafe { self.construction.release(block, layout) }
    }
}

impl Drop for JsonPathOutputHost {
    fn drop(&mut self) {
        self.finish_construction();
    }
}
