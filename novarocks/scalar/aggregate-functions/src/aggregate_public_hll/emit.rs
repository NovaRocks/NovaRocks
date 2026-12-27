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
pub(super) use crate::aggregate_digest_emit::emit;
use crate::aggregate_fold_window::observed;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::position_order::scratch;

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
