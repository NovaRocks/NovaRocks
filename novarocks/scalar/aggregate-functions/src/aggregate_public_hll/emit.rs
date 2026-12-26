// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::aggregate_fold_window::observed;
use arrow_array::builder::BinaryBuilder;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::position_order::scratch;
use novarocks_functions::scalar_output_operation::with_scalar_output_peak;
use novarocks_functions::scalar_output_resources::flat_utf8_output_peak;
use std::io::Write;

impl PublicHllAggregate {
    pub(super) fn build<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a PublicHllState>,
        host: &Arc<dyn AggregateStateAllocator>,
        intermediate: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        observed(control, |work, control| {
            let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
            let mut payloads = scratch(states.len(), &allocator)?;
            for state in states {
                work.step()?;
                payloads.push(state.serialize(control)?);
            }
            emit(
                payloads.iter(),
                host,
                intermediate.then_some(self.input.state_tag()),
                work,
            )
        })
    }
}

// A present value is always a complete public payload. Only the internal
// exchange adds a per-overload tag and an explicit participation flag.
pub(super) fn emit<'a>(
    payloads: impl ExactSizeIterator<Item = &'a Option<PublicHllBytes>> + Clone,
    host: &Arc<dyn AggregateStateAllocator>,
    tag: Option<u8>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let count = payloads.len();
    let mut total = 0usize;
    for payload in payloads.clone() {
        work.step()?;
        total = total
            .checked_add(payload.as_ref().map_or(0, |bytes| bytes.len()))
            .and_then(|total| total.checked_add(if tag.is_some() { 2 } else { 0 }))
            .ok_or(KernelFailure::ResourceExhausted)?;
    }
    if total > i32::MAX as usize {
        return Err(KernelFailure::ResourceExhausted);
    }
    // Binary and Utf8 both use a flat payload, i32 offsets and validity.
    let peak = flat_utf8_output_peak(total, count)?;
    let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
    let output = with_scalar_output_peak(peak, Arc::clone(host), &allocator, work, |work| {
        let mut output = BinaryBuilder::with_capacity(count, total);
        for payload in payloads {
            work.step()?;
            if let Some(tag) = tag {
                output
                    .write_all(&[tag, u8::from(payload.is_some())])
                    .map_err(|_| internal("failed to append HyperLogLog state header"))?;
            } else if payload.is_none() {
                output.append_null();
                continue;
            }
            if let Some(bytes) = payload {
                for chunk in bytes.chunks(MAX_UNOBSERVED_KERNEL_WORK as usize) {
                    work.advance(chunk.len())?;
                    output
                        .write_all(chunk)
                        .map_err(|_| internal("failed to append HyperLogLog payload"))?;
                }
            }
            // BinaryBuilder's Write appends to the open row without advancing its offset.
            output.append_value([]);
        }
        Ok(Arc::new(output.finish()) as ArrayRef)
    })?;
    Ok(output.values)
}
