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

//! DISTINCT for grouped aggregates whose state cannot recognise a repeated row.
//! Each group admits a row of arguments once and then runs the ordinary kernel.
//!
//! Design: ADR-0476 (docs/adr/ADR-0476-wrap-grouped-aggregates-for-distinct-input.md)

use crate::aggregate_distinct_key::{self as key, Bound, DistinctKeys};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::kernel_control::{KernelControlObservation, compile_failure, invalid};
use crate::kernel_input::EvaluationCheckpoints;
use crate::*;
use arrow_array::ArrayRef;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use novarocks_value_arrays::hash_eq::PreparedKeyOperations;
use std::sync::Arc;

/// Finish one prepared grouped call. An overload without registered semantics
/// makes no promise about repeated rows, so it is wrapped.
pub(crate) fn install<K: PreparedAggregateKernel>(
    kernel: Arc<K>,
    semantics: Option<AggregateSemantics>,
    control: &dyn PureCompileControl,
) -> Result<PreparedAggregateHandle, KernelFailure> {
    let contract = kernel.contract();
    let distinct = match contract.state_interpretation() {
        Some(original) => original.distinct,
        None => contract.distinct(),
    };
    let mode = semantics.map_or(
        AggregateDistinctMode::Wrap,
        AggregateSemantics::distinct_mode,
    );
    if !distinct || mode != AggregateDistinctMode::Wrap {
        return PreparedAggregateHandle::from_typed(kernel, control);
    }
    if contract.phase() != AggregateKernelPhase::Single {
        return Err(invalid(
            "DISTINCT aggregate input requires the Single phase of its call",
        ));
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
        .map_err(compile_failure)?;
    let keys = contract
        .logical_argument_types()
        .map(|input| key::prepare(input, &mut work))
        .collect::<Result<Box<[_]>, _>>();
    let keys = work.finish_result(keys, compile_failure)?;
    PreparedAggregateHandle::from_typed(
        Arc::new(DistinctInput {
            inner: kernel,
            keys,
        }),
        control,
    )
}

#[derive(Debug)]
pub(crate) struct DistinctInput<K> {
    inner: Arc<K>,
    keys: Box<[PreparedKeyOperations]>,
}

pub(crate) struct DistinctState<S> {
    inner: S,
    seen: DistinctKeys,
}

pub(crate) struct DistinctUpdate<'a, B> {
    input: SelectedAggregateUpdateInput<'a, 'a>,
    keys: Vec<Bound<'a>>,
    inner: B,
}

fn observed<T>(
    control: &dyn KernelEvaluationControl,
    f: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let observation = KernelControlObservation::new(control);
    observation.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(&observation);
    let result = f(&mut work);
    let result = work.finish_result(result);
    observation.finish(result)
}

fn inner_state<S>(state: &DistinctState<S>) -> &S {
    &state.inner
}

impl<K: PreparedAggregateKernel> DistinctInput<K> {
    fn bind<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Vec<Bound<'a>>, KernelFailure> {
        observed(control, |work| {
            let arguments = input.logical_arguments();
            work.step()?;
            if arguments.len() != self.keys.len() {
                return Err(invalid(
                    "DISTINCT aggregate update differs from its argument channels",
                ));
            }
            self.keys
                .iter()
                .zip(arguments)
                .map(|(key, argument)| Bound::bind(key, argument.array(), work))
                .collect()
        })
    }

    /// Whether this row is the first of its group with these arguments.
    fn admit<B>(
        &self,
        state: &mut DistinctState<K::State>,
        prepared: &DistinctUpdate<'_, B>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        observed(control, |work| {
            let row =
                prepared.input.selection().row(ordinal).ok_or_else(|| {
                    invalid("DISTINCT aggregate selected ordinal is out of bounds")
                })?;
            let arguments = prepared.input.logical_arguments();
            let row_key = prepared
                .keys
                .iter()
                .zip(arguments)
                .map(|(key, argument)| (key, argument.value_row(ordinal, row)));
            state.seen.admit_row(row_key, work)
        })
    }
}

// The wrapper keeps the defaults of three methods. Keys are read from plain
// carriers, and the seen rows can neither be exchanged nor copied cheaply, so
// there are no accepted encodings, local stages or forked states.
impl<K: PreparedAggregateKernel> PreparedAggregateKernel for DistinctInput<K> {
    type State = DistinctState<K::State>;
    type PreparedUpdateBatch<'batch>
        = DistinctUpdate<'batch, K::PreparedUpdateBatch<'batch>>
    where
        Self: 'batch;
    type PreparedMergeBatch<'batch>
        = K::PreparedMergeBatch<'batch>
    where
        Self: 'batch;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        self.inner.contract()
    }

    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }

    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        Err(invalid(
            "DISTINCT aggregate input requires a host allocator",
        ))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        let host = allocator
            .ok_or_else(|| invalid("DISTINCT aggregate input requires a host allocator"))?;
        let seen = observed(control, |work| {
            work.step()?;
            HostAggregateAllocator::for_state(host.clone()).map(DistinctKeys::new)
        })?;
        let inner = self
            .inner
            .create_state_with_allocator(Some(host), control)?;
        Ok(DistinctState { inner, seen })
    }

    fn prepare_update<'batch>(
        &'batch self,
        input: SelectedAggregateUpdateInput<'batch, 'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'batch>, KernelFailure> {
        let keys = self.bind(input, control)?;
        let inner = self.inner.prepare_update(input, control)?;
        Ok(DistinctUpdate { input, keys, inner })
    }

    fn update_row<'batch>(
        &self,
        state: &mut Self::State,
        prepared: &Self::PreparedUpdateBatch<'batch>,
        selected_ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if !self.admit(state, prepared, selected_ordinal, control)? {
            return Ok(());
        }
        self.inner
            .update_row(&mut state.inner, &prepared.inner, selected_ordinal, control)
    }

    fn prepare_merge<'batch>(
        &'batch self,
        input: SelectedAggregateMergeInput<'batch, 'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'batch>, KernelFailure> {
        self.inner.prepare_merge(input, control)
    }

    fn merge_row<'batch>(
        &self,
        state: &mut Self::State,
        prepared: &Self::PreparedMergeBatch<'batch>,
        selected_ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        self.inner
            .merge_row(&mut state.inner, prepared, selected_ordinal, control)
    }

    fn build_intermediate<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        Self::State: 'state,
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        self.inner
            .build_intermediate(states.map(inner_state), control)
    }

    fn build_final<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        Self::State: 'state,
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        self.inner.build_final(states.map(inner_state), control)
    }

    fn has_invocation_data(&self) -> bool {
        self.inner.has_invocation_data()
    }

    fn requires_empty_update_preparation(&self) -> bool {
        self.inner.requires_empty_update_preparation()
    }

    fn requires_emission_context(&self) -> bool {
        self.inner.requires_emission_context()
    }

    fn requires_helper_memory(&self) -> bool {
        self.inner.requires_helper_memory()
    }

    fn prepare_update_evaluation<'batch>(
        &'batch self,
        input: SelectedAggregateUpdateInput<'batch, 'batch>,
        mapping: &[usize],
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'batch>, EvaluationFailure> {
        let keys = self.bind(input, control)?;
        let inner = self
            .inner
            .prepare_update_evaluation(input, mapping, allocator, control)?;
        Ok(DistinctUpdate { input, keys, inner })
    }

    fn update_row_evaluation<'batch>(
        &self,
        state: &mut Self::State,
        prepared: &Self::PreparedUpdateBatch<'batch>,
        selected_ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), EvaluationFailure> {
        if !self.admit(state, prepared, selected_ordinal, control)? {
            return Ok(());
        }
        self.inner.update_row_evaluation(
            &mut state.inner,
            &prepared.inner,
            selected_ordinal,
            control,
        )
    }

    fn prepare_merge_evaluation<'batch>(
        &'batch self,
        input: SelectedAggregateMergeInput<'batch, 'batch>,
        mapping: &[usize],
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'batch>, EvaluationFailure> {
        self.inner
            .prepare_merge_evaluation(input, mapping, allocator, control)
    }

    fn merge_row_evaluation<'batch>(
        &self,
        state: &mut Self::State,
        prepared: &Self::PreparedMergeBatch<'batch>,
        selected_ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), EvaluationFailure> {
        self.inner
            .merge_row_evaluation(&mut state.inner, prepared, selected_ordinal, control)
    }

    fn build_intermediate_evaluation<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        Self::State: 'state,
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        self.inner
            .build_intermediate_evaluation(states.map(inner_state), control)
    }

    fn build_final_evaluation<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        Self::State: 'state,
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        self.inner
            .build_final_evaluation(states.map(inner_state), control)
    }

    fn build_intermediate_evaluation_with_context<'state, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        Self::State: 'state,
        I: ExactSizeIterator<Item = &'state Self::State> + Clone,
    {
        self.inner.build_intermediate_evaluation_with_context(
            states.map(inner_state),
            context,
            control,
        )
    }

    fn build_final_evaluation_with_context<'state, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        Self::State: 'state,
        I: ExactSizeIterator<Item = &'state Self::State> + Clone,
    {
        self.inner
            .build_final_evaluation_with_context(states.map(inner_state), context, control)
    }

    fn prepared_update_retained_bytes(&self, prepared: &Self::PreparedUpdateBatch<'_>) -> usize {
        self.inner.prepared_update_retained_bytes(&prepared.inner)
    }

    fn prepared_merge_retained_bytes(&self, prepared: &Self::PreparedMergeBatch<'_>) -> usize {
        self.inner.prepared_merge_retained_bytes(prepared)
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        self.inner.retained_bytes(&state.inner)
            + state.seen.allocator().metadata_bytes()
            + state.seen.retained_bytes()
    }
}
