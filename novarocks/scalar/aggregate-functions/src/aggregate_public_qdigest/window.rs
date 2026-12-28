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
use crate::aggregate_window_adapter::tracked::{FrameFold, WindowChannel};

impl FrameFold for Kernel {
    fn window_add(
        &self,
        state: &mut Self::State,
        logical: &[(&ArrayRef, usize)],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if let Some(sample) = self.contribution(logical.iter().copied())? {
            sample.apply(&mut state.value, &state.owner, work.control())?;
        }
        Ok(())
    }
    fn window_result(
        &self,
        state: &mut Self::State,
        allocator: &Allocator,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let value = state
            .value
            .as_ref()
            .map(|value| value.serialize_in(allocator, work.control()))
            .transpose()?;
        self.output(std::iter::once(&value), host, work)
    }

    type Frame = Option<PublicQDigestBytes>;
    type Prefix = Option<PublicQDigest>;

    fn prefix_bytes(&self, prefix: &Self::Prefix) -> usize {
        prefix.as_ref().map_or(0, PublicQDigest::retained_bytes)
    }

    fn frame(
        &self,
        logical: &[WindowChannel],
        rows: &[usize],
        allocator: &Allocator,
        host: &Arc<dyn AggregateStateAllocator>,
        prefix: &mut Option<Self::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self::Frame, KernelFailure> {
        work.flush()?;
        let slot = prefix.get_or_insert(None);
        for &row in rows {
            work.step()?;
            if let Some(sample) =
                self.contribution(logical.iter().map(|channel| channel.input(row)))?
            {
                sample.apply(slot, host, work.control())?;
            }
        }
        slot.as_ref()
            .map(|value| value.serialize_in(allocator, work.control()))
            .transpose()
    }

    fn save_frames(&self) -> bool {
        // Merging an imported decaying digest reads the clock. Emission must
        // reuse the exact snapshot measured by the layout pass.
        self.operation == Operation::Merge
    }
    fn saved_bytes(&self, frame: &Self::Frame) -> usize {
        frame.as_ref().map_or(0, |bytes| bytes.capacity())
    }
    fn output<'a>(
        &self,
        frames: impl ExactSizeIterator<Item = &'a Self::Frame> + Clone,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        emit(frames, host, None, work)
    }
}
