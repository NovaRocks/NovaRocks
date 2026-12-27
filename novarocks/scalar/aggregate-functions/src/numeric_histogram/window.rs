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
        // The frame owner already applies DISTINCT before each update.
        if let Some((limit, value, weight)) = self.contribution(logical.iter().copied())? {
            Self::add_contribution(state, limit, value, weight, work.control())?;
        }
        Ok(())
    }

    fn window_result(
        &self,
        state: &mut Self::State,
        _: &Allocator,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let buckets = state
            .value
            .as_mut()
            .map(|histogram| histogram.compact(work.control()))
            .transpose()?;
        self.output(std::iter::once(&buckets), host, work)
    }

    type Frame = Option<buckets::Buckets>;
    type Prefix = Option<Histogram>;

    fn frame(
        &self,
        logical: &[WindowChannel],
        rows: &[usize],
        allocator: &Allocator,
        _: &Arc<dyn AggregateStateAllocator>,
        prefix: &mut Option<Self::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self::Frame, KernelFailure> {
        work.flush()?;
        // The layout pass owns the temporary prefix. Snapshots share the
        // partition allocator, whose metadata is accounted once per partition.
        let state = prefix.get_or_insert(None);
        for &row in rows {
            work.step()?;
            if let Some((limit, value, weight)) =
                self.contribution(logical.iter().map(|channel| channel.input(row)))?
            {
                let histogram = match &mut *state {
                    Some(h) => h,
                    slot => slot.insert(Histogram::new(limit, allocator)?),
                };
                histogram.add(value, weight, work.control())?;
            }
        }
        state
            .as_mut()
            .map(|histogram| histogram.compact(work.control()))
            .transpose()
    }

    // Compaction affects subsequent frames. A sparse emission must read the
    // original layout pass, even when its first selected row is the last row.
    fn save_frames(&self) -> bool {
        true
    }
    fn saved_bytes(&self, frame: &Self::Frame) -> usize {
        frame
            .as_ref()
            .map_or(0, |b| b.capacity() * size_of::<(f64, f64)>())
    }
    // A negative weight can move a center onto its neighbor. The next
    // compaction coalesces the two even when no rows have been appended.
    fn repeat_output(&self) -> bool {
        true
    }

    fn output<'a>(
        &self,
        frames: impl ExactSizeIterator<Item = &'a Self::Frame> + Clone,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        output::emit(frames, self.contract.final_type().data_type(), host, work)
    }
}
