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

//! A partial is a nullable S. A live Slice can temporarily be NULL, so
//! participation is recorded separately until the state crosses an output.
#[cfg(test)]
mod tests;

use crate::aggregate_basic_owner::{self, Fold};
use crate::aggregate_fold_window::observed;
use crate::aggregate_window_adapter::tracked::{FrameFold, WindowChannel, prepare_fold};
use crate::registration::Aggregate;
use arrow_array::{Array, ArrayRef};
use novarocks_functions::aggregate_callback::ReduceState;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator as Allocator;
use novarocks_functions::aggregate_scalar::{
    ScalarWork, TrackedAggScalarValue, build_tracked_scalar_array, tracked_scalar_from_typed_array,
};
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::sync::Arc;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    Aggregate::exact("reduce_agg", 4, "(T,S,function(S,T,S),function(S,S,S))->S")
        .meaning(AggregateSemantics::Reduce)
        .display(&[("T, S, function(S,T,S), function(S,S,S)", "S")])
        .description("Reduces all input values into a single value")
        .install(
            builder,
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
            |name, d, r| aggregate_basic_owner::build(name, d, r, Reduce),
        )?;
    Ok(())
}

#[derive(Clone, Copy)]
struct Reduce;
impl Fold for Reduce {
    type Kernel = Kernel;
    fn arity(self) -> usize {
        4
    }
    fn supports_distinct(self) -> bool {
        false
    }
    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        _: &mut CompileCheckpoints<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Kernel>, KernelFailure> {
        let carrier = ReduceState::for_type(contract.final_type())
            .ok_or_else(|| invalid("unsupported reduce_agg state"))?;
        Ok(Arc::new(Kernel { contract, carrier }))
    }
    fn window(
        aggregate: Arc<Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        prepare_fold(aggregate, contract, control)
    }
}

#[derive(Debug)]
struct Kernel {
    contract: Arc<AggregateCallContract>,
    carrier: ReduceState,
}

type Scalar = TrackedAggScalarValue<Allocator>;
type Input<'a> = (&'a ArrayRef, usize);
struct State {
    alloc: Allocator,
    participated: bool,
    current: Option<Scalar>,
    failed: bool,
}
impl State {
    fn new(alloc: Allocator) -> Self {
        Self {
            alloc,
            participated: false,
            current: None,
            failed: false,
        }
    }
    fn retained_bytes(&self) -> usize {
        self.alloc.metadata_bytes()
            + match &self.current {
                Some(Scalar::Utf8(bytes) | Scalar::Binary(bytes)) => bytes.len(),
                _ => 0,
            }
    }
}
impl Kernel {
    fn store(
        &self,
        state: &mut State,
        (array, row): Input<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let value = tracked_scalar_from_typed_array(
            array,
            row,
            Some(self.contract.final_type().value_type()),
            &state.alloc,
            &mut ScalarWork::new(Some(work)),
        )?;
        if value.is_none() && self.carrier == ReduceState::Primitive {
            return Err(internal(
                "reduce_agg callback returned null for a primitive state",
            ));
        }
        state.current = value;
        state.participated = true;
        Ok(())
    }
    fn apply(
        &self,
        state: &mut State,
        initial: Option<Input<'_>>,
        right: Input<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        work.step()?;
        if right.0.is_null(right.1) || initial.is_some_and(|(a, i)| a.is_null(i)) {
            return Ok(());
        }
        let current;
        let left = if state.participated {
            current = self.array(vec![state.current.as_ref()], work)?;
            (&current, 0)
        } else if let Some(initial) = initial {
            initial
        } else {
            return self.store(state, right, work);
        };
        work.flush()?;
        let output =
            work.control()
                .aggregate_callback(usize::from(initial.is_none()), left, right)?;
        self.store(state, (&output, 0), work)
    }
    fn array(
        &self,
        values: Vec<Option<&Scalar>>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let ty = self.contract.final_type();
        build_tracked_scalar_array(
            ty.data_type(),
            Some(ty.value_type()),
            values,
            &mut ScalarWork::new(Some(work)),
        )
    }
    fn emit<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a State>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut values = Vec::new();
        values
            .try_reserve_exact(states.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for state in states {
            work.step()?;
            if state.failed {
                return Err(KernelFailure::InstanceFailed);
            }
            if state.participated && state.current.is_none() {
                return Err(internal("reduce_agg cannot emit a null callback result"));
            }
            values.push(state.current.as_ref());
        }
        self.array(values, work)
    }
}
impl FrameFold for Kernel {
    fn window_add(
        &self,
        state: &mut Self::State,
        logical: &[(&ArrayRef, usize)],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.apply(state, Some(logical[1]), logical[0], work)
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
            self.apply(
                &mut state,
                Some(logical[1].input(row)),
                logical[0].input(row),
                work,
            )?;
        }
        Ok(state)
    }
    fn saved_bytes(&self, state: &State) -> usize {
        self.retained_bytes(state)
    }
    fn output<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a State> + Clone,
        _: &Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.emit(states, work)
    }
}
impl PreparedAggregateKernel for Kernel {
    type State = State;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn supports_local_stages(&self) -> bool {
        !self.contract.distinct() && self.contract.order_keys().is_empty()
    }
    fn clone_for_local_phase(
        &self,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, KernelFailure> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 0)
            .map_err(compile_failure)?;
        if !self.supports_local_stages() || !Arc::ptr_eq(contract.call(), self.contract.call()) {
            return Err(invalid("reduce_agg local stage changed its source binding"));
        }
        Ok(Arc::new(Self {
            contract,
            carrier: self.carrier,
        }))
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }
    fn retained_bytes(&self, state: &State) -> usize {
        state.retained_bytes()
    }
    fn create_state(&self, control: &dyn KernelEvaluationControl) -> Result<State, KernelFailure> {
        self.create_state_with_allocator(None, control)
    }
    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<State, KernelFailure> {
        control.checkpoint(0)?;
        Ok(State::new(Allocator::for_state(allocator.ok_or_else(
            || invalid("reduce_agg state requires its host allocator"),
        )?)?))
    }
    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
            || input.logical_arguments().len() != 2
            || !input.order_arguments().is_empty()
        {
            return Err(invalid(
                "reduce_agg aggregate update differs from its checked call",
            ));
        }
        Ok(input)
    }
    fn update_row<'a>(
        &self,
        state: &mut State,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if state.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work, _| {
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| internal("invalid reduce_agg update ordinal"))?;
            let args = input.logical_arguments();
            let value = |i: usize| (args[i].array(), args[i].value_row(ordinal, row));
            self.apply(state, Some(value(1)), value(0), work)
        });
        state.failed = result.is_err();
        result
    }
    fn prepare_merge<'a>(
        &'a self,
        input: SelectedAggregateMergeInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
            || !self.supports_local_stages()
        {
            return Err(invalid("reduce_agg merge differs from its checked call"));
        }
        Ok(input)
    }
    fn merge_row<'a>(
        &self,
        state: &mut State,
        input: &Self::PreparedMergeBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if state.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work, _| {
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| internal("invalid reduce_agg merge ordinal"))?;
            let arg = input.state();
            self.apply(
                state,
                None,
                (arg.array(), arg.value_row(ordinal, row)),
                work,
            )
        });
        state.failed = result.is_err();
        result
    }
    fn build_intermediate<'s, I: ExactSizeIterator<Item = &'s State>>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        self.build_final(states, control)
    }
    fn build_final<'s, I: ExactSizeIterator<Item = &'s State>>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        observed(control, |work, _| self.emit(states, work))
    }
}
