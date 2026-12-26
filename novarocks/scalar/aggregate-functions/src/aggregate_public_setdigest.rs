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

//! SetDigest folds keep public values separate from tagged partial states.
//! The first participating merge input supplies its own sample capacity and HLL precision.

mod input;
#[cfg(test)]
mod tests;
mod window;

use crate::aggregate_basic_owner::Fold;
use crate::aggregate_count_distinct_core::CountDistinctState;
use crate::aggregate_digest_emit::emit;
use crate::aggregate_fold_window::observed;
use arrow_array::{Array, ArrayRef, BinaryArray};
use arrow_schema::DataType;
pub(crate) use input::supports_make_input;
use input::{InputKind, RowValue};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator as Allocator;
use novarocks_functions::aggregate_scalar::ScalarWork;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::position_order::scratch;
use novarocks_functions::public_setdigest::{PublicSetDigest, SetDigestBytes};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, PureCompileControl, ValueKind, ValueLogicalType,
};
use std::sync::Arc;

pub(super) const STATE_FORMAT: &str = "setdigest-airlift-451-envelope-v1";
const STATE_TAG: u8 = 48;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Operation {
    Build,
    Merge,
}

#[derive(Debug)]
pub(super) struct Kernel {
    contract: Arc<AggregateCallContract>,
    input: InputKind,
}

pub(super) struct State {
    owner: Arc<dyn AggregateStateAllocator>,
    value: Option<PublicSetDigest>,
    keys: Option<CountDistinctState<Allocator>>,
}

impl Fold for Operation {
    type Kernel = Kernel;

    fn arity(self) -> usize {
        1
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

        let distinct = contract
            .state_interpretation()
            .map_or(contract.distinct(), |original| original.distinct);
        if contract.call().logical_argument_count() != 1
            || contract.logical_argument_types().len() != 1
            || output.logical_type() != ValueLogicalType::SetDigest
            || output.data_type() != &DataType::Binary
            || !output.nullable()
            || !contract.order_keys().is_empty()
            || (distinct && !self.supports_distinct())
            || ((distinct || self == Self::Merge)
                && contract.phase() != AggregateKernelPhase::Single)
            || contract.merge_state().is_some_and(|binding| {
                let ty = &binding.intermediate_type;
                ty.value_type().kind() != &ValueKind::Binary
                    || ty.data_type() != &DataType::Binary
                    || ty.nullable()
            })
        {
            return Err(invalid(
                "SetDigest aggregate has incompatible result or stage metadata",
            ));
        }
        let argument = contract
            .logical_argument_types()
            .next()
            .ok_or_else(|| invalid("SetDigest aggregate lacks its input"))?;
        let input = match self {
            Self::Build => InputKind::from_type(argument)
                .ok_or_else(|| invalid("SetDigest has no specialization for this input"))?,
            Self::Merge
                if argument.logical_type() == ValueLogicalType::SetDigest
                    && argument.data_type() == &DataType::Binary =>
            {
                InputKind::Digest
            }
            Self::Merge => return Err(invalid("merge_set_digest requires a SetDigest input")),
        };
        Ok(Arc::new(Kernel { contract, input }))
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
        .ok_or_else(|| invalid("SetDigest input differs from its selected carrier"))
}

impl State {
    fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<SetDigestBytes>, KernelFailure> {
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
                *slot = Some(PublicSetDigest::from_bytes(
                    bytes,
                    Arc::clone(&self.owner),
                    control,
                )?);
                Ok(())
            }
        }
    }

    // One bound argument type per group. Keep complete SQL identity keys
    // independently of the lossy MinHash sample and its count saturation.
    fn admit(
        &mut self,
        key: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        let keys = match &mut self.keys {
            Some(keys) => keys,
            slot => slot.insert(CountDistinctState::new(Allocator::for_state(Arc::clone(
                &self.owner,
            ))?)),
        };
        let before = keys.len();
        let mut work = EvaluationCheckpoints::new(control);
        let result = keys.insert_with_work(key, &mut ScalarWork::new(Some(&mut work)));
        work.finish_result(result)?;
        Ok(keys.len() != before)
    }
}

impl Kernel {
    fn add(
        &self,
        state: &mut State,
        (array, row): (&ArrayRef, usize),
        distinct: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let Some(value) = self.input.read_value(array, row, control)? else {
            return Ok(());
        };
        if matches!(self.input, InputKind::Digest) {
            let RowValue::Bytes(bytes) = value else {
                return Err(invalid("merge_set_digest requires a binary carrier"));
            };
            return state.merge(bytes, control);
        }
        if distinct {
            let admitted = match value {
                RowValue::Long { identity, .. } => state.admit(&identity.to_le_bytes(), control)?,
                RowValue::Bytes(bytes) => state.admit(bytes, control)?,
            };
            if !admitted {
                return Ok(());
            }
        }
        let digest = match &mut state.value {
            Some(digest) => digest,
            slot => slot.insert(PublicSetDigest::new(Arc::clone(&state.owner), control)?),
        };
        match value {
            RowValue::Long { raw, .. } => digest.add_long(raw, control),
            RowValue::Bytes(bytes) => digest.add_slice(bytes, control),
        }
    }

    fn combine(
        &self,
        state: &mut State,
        input: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let payload = match input {
            [STATE_TAG, 0] => return Ok(()),
            [STATE_TAG, 1, bytes @ ..] => bytes,
            _ => return Err(internal("SetDigest phase state has a foreign envelope")),
        };
        let incoming =
            PublicSetDigest::from_state_bytes(payload, Arc::clone(&state.owner), control)?;
        match &mut state.value {
            Some(digest) => digest.merge(&incoming, control),
            slot => {
                *slot = Some(incoming);
                Ok(())
            }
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
                intermediate.then_some(STATE_TAG),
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
        !matches!(self.input, InputKind::Digest) && !self.contract.distinct()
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
            return Err(invalid("SetDigest local stage changed its source binding"));
        }
        Ok(Arc::new(Self {
            contract,
            input: self.input,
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
            "SetDigest state requires its original allocation host",
        ))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        let owner =
            allocator.ok_or_else(|| invalid("SetDigest state lacks its allocation host"))?;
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
            return Err(invalid("SetDigest update differs from its checked call"));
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
            .ok_or_else(|| invalid("SetDigest update row is outside its selection"))?;
        let [argument] = input.logical_arguments() else {
            return Err(invalid("SetDigest update requires one value argument"));
        };
        self.add(
            state,
            (argument.array(), argument.value_row(ordinal, row)),
            self.contract.distinct(),
            control,
        )
    }

    fn prepare_merge<'batch>(
        &'batch self,
        input: SelectedAggregateMergeInput<'batch, 'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'batch>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.supports_local_stages()
            || self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid("SetDigest merge differs from its checked call"));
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
            .ok_or_else(|| invalid("SetDigest merge row is outside its selection"))?;
        let source = input.state();
        let row = source.value_row(ordinal, selection_row);
        let values = read::<BinaryArray>(source.array())?;
        if row >= values.len() || values.is_null(row) {
            return Err(internal("SetDigest phase state is missing"));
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
        Err(invalid("SetDigest requires its original emission host"))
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
        if !self.supports_local_stages() {
            return Err(invalid("SetDigest single-stage call has no phase state").into());
        }
        let host = context
            .allocator()
            .ok_or_else(|| invalid("SetDigest output lacks its allocation host"))?;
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
            .ok_or_else(|| invalid("SetDigest output lacks its allocation host"))?;
        self.build(states, host, false, control).map_err(Into::into)
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state
            .value
            .as_ref()
            .map_or(0, PublicSetDigest::retained_bytes)
            + state.keys.as_ref().map_or(0, |keys| {
                keys.allocator.metadata_bytes() + keys.retained_bytes()
            })
    }
}
