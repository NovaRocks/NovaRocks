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
use super::*;
use crate::aggregate_window_adapter::tracked::{FrameFold, WindowChannel, prepare_fold};
pub(super) fn prepare(
    kernel: Arc<Kernel>,
    contract: Arc<WindowCallContract>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
    prepare_fold(kernel, contract, control)
}
impl FrameFold for Kernel {
    fn window_add(
        &self,
        state: &mut Self::State,
        logical: &[(&ArrayRef, usize)],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.add(
            state,
            logical[0],
            logical.get(1).copied(),
            std::iter::empty(),
            true,
            work,
        )
    }
    fn window_result(
        &self,
        state: &mut Self::State,
        _: &Allocator,
        host: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.output(std::iter::once(&*state), host, work)
    }

    type Frame = State;
    type Prefix = ();
    fn frame(
        &self,
        logical: &[WindowChannel],
        rows: &[usize],
        allocator: &Allocator,
        _: &Arc<dyn AggregateStateAllocator>,
        _: &mut Option<Self::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<State, KernelFailure> {
        let mut state = State::new(allocator.clone());
        for &row in rows {
            self.add(
                &mut state,
                logical[0].input(row),
                logical.get(1).map(|v| v.input(row)),
                std::iter::empty(),
                true,
                work,
            )?;
        }
        Ok(state)
    }
    fn output<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a State> + Clone,
        _: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.emit(states, true, work)
    }
}
