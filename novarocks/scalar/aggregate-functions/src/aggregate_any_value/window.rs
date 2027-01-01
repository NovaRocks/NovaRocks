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
//! A frame keeps its first non-NULL value in frame order.

use super::*;
use crate::aggregate_window_adapter::tracked::{FrameFold, WindowChannel};

impl FrameFold for AnyValueKernel {
    fn ignores_repeated_rows(&self) -> bool {
        true
    }
    fn window_add(
        &self,
        state: &mut Self::State,
        logical: &[(&ArrayRef, usize)],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let (array, row) = logical[0];
        work.step()?;
        state.update_from_array(array, row, &mut ScalarWork::new(Some(work)))
    }
    fn window_result(
        &self,
        state: &mut Self::State,
        _: &HostAggregateAllocator,
        _: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.values(std::iter::once(&*state), false, work)
    }

    type Frame = AnyValueState<HostAggregateAllocator>;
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
        let mut state = AnyValueState::new(allocator.clone());
        for &row in rows {
            if state.has_value {
                break;
            }
            self.window_add(&mut state, &[logical[0].input(row)], work)?;
        }
        Ok(state)
    }
    fn output<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a Self::Frame> + Clone,
        _: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.values(states, false, work)
    }
}
