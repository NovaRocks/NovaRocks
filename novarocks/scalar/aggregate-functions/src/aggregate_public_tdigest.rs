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

//! TDigest folds keep public values separate from tagged partial states.
//! The first participating merge input supplies its own compression and layout.

#[cfg(test)]
mod tests;
mod window;

use crate::aggregate_basic_owner::Fold;
use crate::aggregate_digest_emit::emit;
use crate::aggregate_fold_window::observed;
use arrow_array::{Array, ArrayRef, BinaryArray, Float64Array};
use arrow_schema::DataType;
use hashbrown::{HashSet, hash_map::DefaultHashBuilder};
use novarocks_failure_types::{FailureProjection, kernel_reason};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator as Allocator;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::position_order::scratch;
use novarocks_functions::public_tdigest::{PublicTDigest, PublicTDigestBytes};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, PureCompileControl, ValueKind, ValueLogicalType,
};
use std::sync::Arc;

pub(super) const STATE_FORMAT: &str = "tdigest-airlift-451-envelope-v1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Operation {
    Build,
    Merge,
}

#[derive(Debug)]
pub(super) struct Kernel {
    contract: Arc<AggregateCallContract>,
    operation: Operation,
}

type Keys = HashSet<[u64; 2], DefaultHashBuilder, Allocator>;

pub(super) struct State {
    owner: Arc<dyn AggregateStateAllocator>,
    value: Option<PublicTDigest>,
    keys: Option<Keys>,
}

impl Fold for Operation {
    type Kernel = Kernel;

    fn arity(self) -> usize {
        1
    }

    fn accepts_arity(self, arity: usize) -> bool {
        arity == 1 || (self == Self::Build && arity == 2)
    }

    fn supports_distinct(self) -> bool {
        self == Self::Build
    }

    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        work: &mut CompileCheckpoints<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        work.step().map_err(compile_failure)?;
        let output = contract.final_type();
        let arity = contract.call().logical_argument_count();
        let distinct = contract
            .state_interpretation()
            .map_or(contract.distinct(), |original| original.distinct);
        if !self.accepts_arity(arity)
            || contract.logical_argument_types().len() != arity
            || output.logical_type() != ValueLogicalType::TDigest
            || output.data_type() != &DataType::Binary
            || !output.nullable()
            || !contract.order_keys().is_empty()
            || (distinct
                && (!self.supports_distinct() || contract.phase() != AggregateKernelPhase::Single))
            || contract.merge_state().is_some_and(|binding| {
                let ty = &binding.intermediate_type;
                ty.value_type().kind() != &ValueKind::Binary
                    || ty.data_type() != &DataType::Binary
                    || ty.nullable()
            })
        {
            return Err(invalid(
                "TDigest aggregate has incompatible result or stage metadata",
            ));
        }
        for input in contract.logical_argument_types() {
            let valid = match self {
                Self::Merge => {
                    input.logical_type() == ValueLogicalType::TDigest
                        && input.data_type() == &DataType::Binary
                }
                Self::Build => {
                    matches!(
                        input.value_type().kind(),
                        ValueKind::Scalar(DataType::Float64)
                    ) && input.data_type() == &DataType::Float64
                }
            };
            if !valid {
                return Err(invalid(
                    "TDigest aggregate has a foreign argument declaration",
                ));
            }
        }
        Ok(Arc::new(Kernel {
            contract,
            operation: self,
        }))
    }

    fn window(
        aggregate: Arc<Self::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        crate::aggregate_window_adapter::tracked::prepare_fold(aggregate, contract, control)
    }
}

fn read<T: Array + 'static>(array: &ArrayRef) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| invalid("TDigest input differs from its selected carrier"))
}

impl State {
    fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<PublicTDigestBytes>, KernelFailure> {
        self.value
            .as_ref()
            .map(|value| value.serialize(control))
            .transpose()
    }

    fn merge(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        match &mut self.value {
            Some(digest) => digest.merge_bytes(bytes, control),
            slot => {
                *slot = Some(PublicTDigest::from_bytes(
                    bytes,
                    Arc::clone(&self.owner),
                    control,
                )?);
                Ok(())
            }
        }
    }

    fn admit(
        &mut self,
        value: f64,
        weight: f64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        // The two signed zeros are one SQL key. The digest retains the first
        // representative. A legal weight is finite and at least one.
        let key = [
            if value == 0.0 { 0 } else { value.to_bits() },
            weight.to_bits(),
        ];
        let keys = match &mut self.keys {
            Some(keys) => keys,
            slot => slot.insert(Keys::with_hasher_in(
                DefaultHashBuilder::default(),
                Allocator::try_new(Arc::clone(&self.owner))?,
            )),
        };
        if keys.contains(&key) {
            return Ok(false);
        }
        if keys.len() == keys.capacity() {
            control.checkpoint(0)?;
            keys.try_reserve(1)
                .map_err(|_| keys.allocator().take_failure())?;
            control.checkpoint(0)?;
        }
        Ok(keys.insert(key))
    }
}

impl Kernel {
    fn state_tag(&self) -> u8 {
        // Version 1 uses disjoint tags for the two builders and public merge.
        match self.operation {
            Operation::Build => 32 + self.contract.call().logical_argument_count() as u8 - 1,
            Operation::Merge => 34,
        }
    }

    fn add<'a>(
        &self,
        state: &mut State,
        mut inputs: impl Iterator<Item = (&'a ArrayRef, usize)>,
        distinct: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let (array, row) = inputs
            .next()
            .ok_or_else(|| invalid("TDigest input is missing"))?;
        if array.is_null(row) {
            return Ok(());
        }
        if self.operation == Operation::Merge {
            return state.merge(read::<BinaryArray>(array)?.value(row), control);
        }
        let weight = match inputs.next() {
            Some((weights, index)) if weights.is_null(index) => return Ok(()),
            Some((weights, index)) => read::<Float64Array>(weights)?.value(index),
            None => 1.0,
        };
        let value = read::<Float64Array>(array)?.value(row);
        if distinct && !state.admit(value, weight, control)? {
            return Ok(());
        }
        let digest = match &mut state.value {
            Some(digest) => digest,
            slot => slot.insert(PublicTDigest::try_new(Arc::clone(&state.owner), control)?),
        };
        digest.update(value, weight, control)
    }

    fn combine(
        &self,
        state: &mut State,
        input: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        match input {
            [tag, 0] if *tag == self.state_tag() => Ok(()),
            [tag, 1, bytes @ ..] if *tag == self.state_tag() => {
                // A private phase always writes exactly one complete sketch.
                // Public CAST can accept a trailing suffix, a phase cannot.
                let payload = PublicTDigest::canonical_bytes(bytes, control).map_err(|error| {
                    if error.failure_fact().reason() == kernel_reason::INVALID_TDIGEST {
                        internal("corrupt TDigest phase state")
                    } else {
                        error
                    }
                })?;
                if payload.len() != bytes.len() {
                    return Err(internal("trailing bytes in TDigest phase state"));
                }
                state.merge(payload, control)
            }
            _ => Err(internal("TDigest phase state has a foreign envelope")),
        }
    }

    fn build<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a State>,
        host: &Arc<dyn AggregateStateAllocator>,
        intermediate: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        observed(control, |work, control| {
            let allocator = Allocator::try_new(Arc::clone(host))?;
            let mut payloads = scratch(states.len(), &allocator)?;
            for state in states {
                work.step()?;
                payloads.push(state.serialize(control)?);
            }
            emit(
                payloads.iter(),
                host,
                intermediate.then(|| self.state_tag()),
                work,
            )
        })
    }
}
impl PreparedAggregateKernel for Kernel {
    type State = State;
    type PreparedUpdateBatch<'batch> = SelectedAggregateUpdateInput<'batch, 'batch>;
    type PreparedMergeBatch<'batch> = SelectedAggregateMergeInput<'batch, 'batch>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }

    fn supports_local_stages(&self) -> bool {
        !self.contract.distinct()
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
            return Err(invalid("TDigest local stage changed its source binding"));
        }
        Ok(Arc::new(Self {
            contract,
            operation: self.operation,
        }))
    }

    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }

    fn requires_helper_memory(&self) -> bool {
        true
    }

    fn requires_emission_context(&self) -> bool {
        true
    }

    fn create_state(&self, _: &dyn KernelEvaluationControl) -> Result<Self::State, KernelFailure> {
        Err(invalid(
            "TDigest state requires its original allocation host",
        ))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        let owner = allocator.ok_or_else(|| invalid("TDigest state lacks its allocation host"))?;
        Ok(State {
            owner,
            value: None,
            keys: None,
        })
    }

    fn prepare_update<'batch>(
        &'batch self,
        input: SelectedAggregateUpdateInput<'batch, 'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'batch>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid("TDigest update differs from its checked call"));
        }
        Ok(input)
    }

    fn update_row<'batch>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("TDigest update row is outside its selection"))?;
        let logical = input
            .logical_arguments()
            .iter()
            .map(|a| (a.array(), a.value_row(ordinal, row)));
        self.add(state, logical, self.contract.distinct(), control)
    }

    fn prepare_merge<'batch>(
        &'batch self,
        input: SelectedAggregateMergeInput<'batch, 'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'batch>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid("TDigest merge differs from its checked call"));
        }
        Ok(input)
    }

    fn merge_row<'batch>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let selection_row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("TDigest merge row is outside its selection"))?;
        let source = input.state();
        let row = source.value_row(ordinal, selection_row);
        let values = read::<BinaryArray>(source.array())?;
        if row >= values.len() || values.is_null(row) {
            return Err(internal("TDigest phase state is missing"));
        }
        self.combine(state, values.value(row), control)
    }

    fn build_intermediate<'state, I>(
        &self,
        _: I,
        _: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        Err(invalid("TDigest requires its original emission host"))
    }

    fn build_final<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        self.build_intermediate(states, control)
    }

    fn build_intermediate_evaluation_with_context<'state, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State> + Clone,
    {
        let host = context
            .allocator()
            .ok_or_else(|| invalid("TDigest output lacks its allocation host"))?;
        self.build(states, host, true, control).map_err(Into::into)
    }

    fn build_final_evaluation_with_context<'state, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State> + Clone,
    {
        let host = context
            .allocator()
            .ok_or_else(|| invalid("TDigest output lacks its allocation host"))?;
        self.build(states, host, false, control).map_err(Into::into)
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state
            .value
            .as_ref()
            .map_or(0, PublicTDigest::retained_bytes)
            + state.keys.as_ref().map_or(0, |keys| {
                keys.allocator().metadata_bytes() + keys.raw_table().allocation_info().1.size()
            })
    }
}
