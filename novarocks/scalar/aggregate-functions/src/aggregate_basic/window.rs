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

//! Fold the representative positions selected by the tracked DISTINCT adapter.
use super::*;
use crate::aggregate_window_adapter::tracked::{FrameFold, WindowChannel};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;

// Design: ADR-0449 (docs/adr/ADR-0449-bind-statistical-arguments-before-window-deduplication.md)
impl FrameFold for BasicKernel {
    fn window_add(
        &self,
        state: &mut Self::State,
        logical: &[(&ArrayRef, usize)],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let (array, row) = logical[0];
        let first = read_basic_value(array.as_ref(), row, work)?;
        let second = match logical.get(1) {
            Some((array, row)) => read_basic_value(array.as_ref(), *row, work)?,
            None => None,
        };
        self.core().update(state, first, second, None, work)
    }

    fn window_result(
        &self,
        state: &mut Self::State,
        _: &HostAggregateAllocator,
        _: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.build_final(std::iter::once(&*state), work.control())
    }

    type Frame = BasicState;
    type Prefix = BasicState;

    fn frame(
        &self,
        logical: &[WindowChannel],
        rows: &[usize],
        _: &HostAggregateAllocator,
        _: &Arc<dyn AggregateStateAllocator>,
        prefix: &mut Option<Self::Prefix>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self::Frame, KernelFailure> {
        let state = prefix.get_or_insert_default();
        for &row in rows {
            match logical {
                [a] => self.window_add(state, &[a.input(row)], work)?,
                [a, b] => self.window_add(state, &[a.input(row), b.input(row)], work)?,
                _ => return Err(internal("unexpected statistical window arity")),
            }
        }
        Ok(*state)
    }

    fn output<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a Self::Frame> + Clone,
        _: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.build_final(states, work.control())
    }
}
