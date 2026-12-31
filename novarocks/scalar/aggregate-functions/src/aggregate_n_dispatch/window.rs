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
//! Top N of one frame. A rebuilt frame reads its limit again from its first
//! contributing row. Both profiles keep the same decoded state.

use super::*;
use crate::aggregate_n::final_values;
use crate::aggregate_window_adapter::tracked::{FrameFold, WindowChannel};
use novarocks_functions::aggregate_scalar::{
    ScalarWork, build_scalar_array, build_scalar_array_with_largeint_observation,
};
use novarocks_functions::kernel_input::EvaluationCheckpoints;

type FrameState = PhysicalState<HostAggregateAllocator>;

impl NProfileState {
    fn window_core(&mut self) -> &mut FrameState {
        match self {
            Self::Physical(core) => core,
            Self::LargeInt(state) => state.window_core(),
        }
    }
}

impl NKernel {
    fn add_to_frame(
        &self,
        state: &mut FrameState,
        (values, value_row): (&ArrayRef, usize),
        (limits, limit_row): (&ArrayRef, usize),
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let keep_smallest = match self {
            Self::Physical(kernel) => kernel.keep_smallest,
            Self::LargeInt(kernel) => kernel.keep_smallest,
        };
        work.step()?;
        state.update_from_arrays(
            values,
            value_row,
            limits,
            limit_row,
            keep_smallest,
            &mut ScalarWork::new(Some(work)),
        )
    }
}

impl FrameFold for NKernel {
    fn window_add(
        &self,
        state: &mut Self::State,
        logical: &[(&ArrayRef, usize)],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.add_to_frame(state.window_core(), logical[0], logical[1], work)
    }
    fn window_result(
        &self,
        state: &mut Self::State,
        _: &HostAggregateAllocator,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.output(std::iter::once(&*state.window_core()), host, work)
    }

    type Frame = FrameState;
    type Prefix = ();
    fn frame(
        &self,
        logical: &[WindowChannel],
        rows: &[usize],
        allocator: &HostAggregateAllocator,
        _: &Arc<dyn AggregateStateAllocator>,
        _: &mut Option<Self::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self::Frame, KernelFailure> {
        let mut state = FrameState::new(allocator.clone());
        for &row in rows {
            self.add_to_frame(
                &mut state,
                logical[0].input(row),
                logical[1].input(row),
                work,
            )?;
        }
        Ok(state)
    }
    fn output<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a Self::Frame> + Clone,
        _: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut work = ScalarWork::new(Some(work));
        let values = final_values(states.map(Ok), &mut work)?;
        let output = self.contract().final_type().data_type();
        match self {
            Self::Physical(_) => build_scalar_array(output, values, &mut work),
            Self::LargeInt(_) => {
                build_scalar_array_with_largeint_observation(output, values, &mut work)
            }
        }
    }
}
