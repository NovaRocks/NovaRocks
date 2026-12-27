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
        self.add(state, logical.iter().copied(), false, work.control())
    }
    fn window_result(
        &self,
        state: &mut Self::State,
        _: &Allocator,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let value = state.serialize(work.control())?;
        self.output(std::iter::once(&value), host, work)
    }

    type Frame = Option<PublicTDigestBytes>;
    type Prefix = State;

    fn prefix_bytes(&self, state: &Self::Prefix) -> usize {
        self.retained_bytes(state)
    }

    fn frame(
        &self,
        logical: &[WindowChannel],
        rows: &[usize],
        _: &Allocator,
        host: &Arc<dyn AggregateStateAllocator>,
        prefix: &mut Option<Self::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self::Frame, KernelFailure> {
        work.flush()?;
        let state = match prefix {
            Some(state) => state,
            slot => slot
                .insert(self.create_state_with_allocator(Some(Arc::clone(host)), work.control())?),
        };
        // FrameFold already removes duplicate tuples and discards the prefix
        // when the left edge moves. Serialization takes an independent snapshot.
        for &row in rows {
            work.step()?;
            self.add(
                state,
                logical.iter().map(|channel| channel.input(row)),
                false,
                work.control(),
            )?;
        }
        state.serialize(work.control())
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
