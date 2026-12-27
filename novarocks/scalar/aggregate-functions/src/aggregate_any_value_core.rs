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

//! First-non-NULL state and its original recursive scalar storage.
use arrow_array::ArrayRef;
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_scalar::{
    self as scalar, AggScalarValue, ScalarStateAllocator, ScalarWork, TrackedAggScalarValue,
};

#[derive(Debug)]
pub struct AnyValueState<A: ScalarStateAllocator> {
    pub allocator: A,
    pub has_value: bool,
    pub value: Option<TrackedAggScalarValue<A>>,
    retained: usize,
    pub failed: bool,
}
impl<A: ScalarStateAllocator> AnyValueState<A> {
    pub fn new(allocator: A) -> Self {
        Self {
            allocator,
            has_value: false,
            value: None,
            retained: 0,
            failed: false,
        }
    }
    /// A selected lifecycle refusal invalidates this instance and releases
    /// values published during the refused operation. The legacy shell does
    /// not call this hook and preserves its original retry semantics.
    pub fn latch_failure(&mut self) {
        self.failed = true;
        self.value = None;
        self.has_value = false;
        self.retained = 0;
    }
    pub fn retained_bytes(&self) -> usize {
        self.retained
    }
    pub fn update_from_array(
        &mut self,
        array: &ArrayRef,
        row: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        if self.has_value {
            return Ok(());
        }
        let value = scalar::tracked_scalar_from_array(array, row, &self.allocator, work)?;
        if let Some(value) = value {
            let retained = scalar::tracked_scalar_heap_capacity(&value, work)?;
            self.has_value = true;
            self.value = Some(value);
            self.retained = retained;
        }
        Ok(())
    }
    pub fn output(
        &self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<AggScalarValue>, KernelFailure> {
        if self.has_value {
            self.value
                .as_ref()
                .map(|value| scalar::tracked_scalar_to_output(value, work))
                .transpose()
        } else {
            Ok(None)
        }
    }
}
