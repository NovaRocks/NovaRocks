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

//! Source-loan inputs shared by the allocation probes and public custody tests.

use crate::kernel_control::{internal, invalid};
use crate::opaque_memory::OpaqueAllocationHost;
use crate::{AggregateStateAllocator, KernelDiagnostic, KernelEvaluationControl, KernelFailure};
use arrow_array::{ArrayRef, FixedSizeListArray, Int32Array, ListArray, NullArray, StructArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};
use std::{
    alloc::Layout,
    ptr::NonNull,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

// Only the library test binary installs the request recorder. Exclude the
// host's allocations and control log from its five observation sites.
#[cfg(test)]
use crate::fixtures::requests::without_recording;

#[cfg(not(test))]
fn without_recording<T>(operation: impl FnOnce() -> T) -> T {
    operation()
}

#[derive(Default)]
pub(crate) struct Ledger {
    pub(crate) events: Vec<(bool, usize)>,
    refusal: Option<(usize, KernelFailure)>,
    refused: bool,
    pub(crate) live: Vec<(usize, Layout)>,
    pub(crate) opaque: usize,
}
#[derive(Default)]
pub struct Host {
    pub(crate) ledger: Mutex<Ledger>,
}
impl Host {
    pub fn refuse_at(&self, index: usize, cause: KernelFailure) {
        self.ledger.lock().unwrap().refusal = Some((index, cause));
    }

    pub fn request_count(&self) -> usize {
        self.ledger.lock().unwrap().events.len()
    }

    pub fn opaque_bytes(&self) -> usize {
        self.ledger.lock().unwrap().opaque
    }

    fn admit(&self, opaque: bool, bytes: usize) -> Result<(), KernelFailure> {
        let mut ledger = self.ledger.lock().unwrap();
        assert!(!ledger.refused, "no request after a refusal");
        let at = ledger.events.len();
        ledger.events.push((opaque, bytes));
        if let Some((stop, cause)) = &ledger.refusal
            && *stop == at
        {
            let cause = cause.clone();
            ledger.refused = true;
            return Err(cause);
        }
        if opaque {
            ledger.opaque += bytes;
        }
        Ok(())
    }
    pub fn zero(&self) {
        let ledger = self.ledger.lock().unwrap();
        assert_eq!(ledger.opaque, 0);
        assert!(ledger.live.is_empty());
    }
}
impl AggregateStateAllocator for Host {
    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        without_recording(|| {
            self.admit(false, layout.size())?;
            let pointer = NonNull::new(unsafe { std::alloc::alloc(layout) })
                .ok_or(KernelFailure::ResourceExhausted)?;
            self.ledger
                .lock()
                .unwrap()
                .live
                .push((pointer.as_ptr().addr(), layout));
            Ok(pointer)
        })
    }
    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout) {
        without_recording(|| {
            let mut ledger = self.ledger.lock().unwrap();
            let index = ledger
                .live
                .iter()
                .position(|entry| *entry == (pointer.as_ptr().addr(), layout))
                .expect("release original block exactly once");
            ledger.live.swap_remove(index);
            unsafe {
                std::alloc::dealloc(pointer.as_ptr(), layout);
            }
        })
    }
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }
}
impl OpaqueAllocationHost for Host {
    fn reserve_opaque(&self, bytes: usize) -> Result<(), KernelFailure> {
        without_recording(|| self.admit(true, bytes))
    }
    fn release_opaque(&self, bytes: usize) {
        without_recording(|| {
            let mut ledger = self.ledger.lock().unwrap();
            ledger.opaque = ledger
                .opaque
                .checked_sub(bytes)
                .expect("release live grant once");
        })
    }
}
#[derive(Default)]
pub struct Control {
    pub trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, KernelFailure)>,
}
impl Control {
    pub fn refusing_at(index: usize, cause: KernelFailure) -> Self {
        Self {
            refusal: Some((index, cause)),
            ..Self::default()
        }
    }
}

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        without_recording(|| {
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            trace.push(units);
            if let Some((stop, cause)) = &self.refusal
                && *stop == at
            {
                return Err(cause.clone());
            }
            Ok(())
        })
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("custody never waits")
    }
}
pub fn causes() -> [KernelFailure; 7] {
    [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        invalid("original host failure"),
        internal("original host failure"),
        KernelFailure::Operational(KernelDiagnostic::new("original host failure")),
        KernelFailure::InstanceFailed,
    ]
}
pub struct Owner(pub Arc<AtomicUsize>);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// Pure source data only: no output/expected value is calculated by this fixture.
pub fn nested_custody_cases() -> [ArrayRef; 5] {
    let nulls: ArrayRef = Arc::new(StructArray::new(
        vec![Arc::new(Field::new("nulls", DataType::Null, true))].into(),
        vec![Arc::new(NullArray::new(3))],
        None,
    ));
    let nested: ArrayRef = Arc::new(StructArray::new(
        vec![Arc::new(Field::new(
            "inner",
            nulls.data_type().clone(),
            false,
        ))]
        .into(),
        vec![nulls.clone()],
        None,
    ));
    let fixed: ArrayRef = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Null, true)),
        2,
        Arc::new(NullArray::new(6)),
        None,
    ));
    // Three empty lists still have the real offset Buffer; it must own custody.
    let lists: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", DataType::Null, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 0, 0, 0])),
        Arc::new(NullArray::new(0)),
        None,
    ));
    let mixed: ArrayRef = Arc::new(StructArray::new(
        vec![
            Arc::new(Field::new("nulls", DataType::Null, true)),
            Arc::new(Field::new("values", DataType::Int32, false)),
        ]
        .into(),
        vec![
            Arc::new(NullArray::new(3)),
            Arc::new(Int32Array::from(vec![7, 11, 13])),
        ],
        None,
    ));
    [nulls, nested, fixed, lists, mixed]
}
