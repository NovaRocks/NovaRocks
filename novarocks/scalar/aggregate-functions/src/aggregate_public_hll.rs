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

//! SQL HyperLogLog aggregates use Airlift values and a tagged partial state.
//! A group with no contribution is different from a present empty sketch.

mod emit;
mod window;

use crate::aggregate_basic_owner::{self, Fold};
use crate::registration::AggregateResolver;
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, Int64Array, StringArray, StringViewArray,
};
use arrow_schema::DataType;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::public_hll::{DEFAULT_BUCKET_COUNT, PublicHll, PublicHllBytes};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, PureCompileControl, ValueLogicalType,
};
use std::sync::Arc;

pub(super) fn definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: Arc<AggregateResolver>,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let operation = match resolver.primary_semantics() {
        Some(AggregateSemantics::ApproxSet) => Operation::Build,
        Some(AggregateSemantics::MergeHyperLogLog) => Operation::Merge,
        _ => unreachable!("only HyperLogLog aggregates register here"),
    };
    aggregate_basic_owner::build(name, declaration, resolver, operation)
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Operation {
    Build,
    Merge,
}

pub(super) const STATE_FORMAT: &str = "airlift-451-envelope-v1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum HllInput {
    Bigint,
    Double,
    Varchar,
    Digest,
}

impl HllInput {
    pub(super) fn from_value(source: &FunctionValueType) -> Option<Self> {
        use novarocks_scalar_types::ValueKind;
        // Physical carriers are shared with TIME and INTERVAL. Only the SQL
        // scalar declarations and the public digest have a defined hash here.
        match source.value_type().kind() {
            ValueKind::Scalar(DataType::Int64) => Some(Self::Bigint),
            ValueKind::Scalar(DataType::Float64) => Some(Self::Double),
            ValueKind::String | ValueKind::BoundedCharacter(_)
                if matches!(source.data_type(), DataType::Utf8 | DataType::Utf8View) =>
            {
                Some(Self::Varchar)
            }
            ValueKind::Nominal(ValueLogicalType::HyperLogLog) => Some(Self::Digest),
            _ => None,
        }
    }

    fn state_tag(self) -> u8 {
        match self {
            Self::Bigint => 1,
            Self::Double => 2,
            Self::Varchar => 3,
            Self::Digest => 4,
        }
    }
}

#[derive(Debug)]
pub(super) struct PublicHllAggregate {
    contract: Arc<AggregateCallContract>,
    input: HllInput,
}

pub(super) struct PublicHllState {
    owner: Arc<dyn AggregateStateAllocator>,
    value: Option<PublicHll>,
    seen_zero: bool,
}

impl Fold for Operation {
    type Kernel = PublicHllAggregate;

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
        let [FunctionArgumentType::Value(source)] =
            contract.call().selected().argument_types.as_ref()
        else {
            return Err(invalid("HyperLogLog aggregate requires one value input"));
        };
        let input = HllInput::from_value(source)
            .ok_or_else(|| invalid("HyperLogLog aggregate has a foreign argument declaration"))?;
        let distinct = contract
            .state_interpretation()
            .map_or(contract.distinct(), |original| original.distinct);
        if contract.final_type().data_type() != &DataType::Binary
            || contract.final_type().logical_type() != ValueLogicalType::HyperLogLog
            || !contract.final_type().nullable()
            || contract.merge_state().is_some_and(|binding| {
                let ty = &binding.intermediate_type;
                ty.data_type() != &DataType::Binary
                    || ty.logical_type() != ValueLogicalType::Physical
                    || ty.nullable()
            })
            || (self == Self::Merge) != (input == HllInput::Digest)
            || (distinct && contract.phase() != AggregateKernelPhase::Single)
        {
            return Err(invalid(
                "HyperLogLog aggregate requires its exact input and result contracts",
            ));
        }
        Ok(Arc::new(PublicHllAggregate { contract, input }))
    }
    fn window(
        aggregate: Arc<Self::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        crate::aggregate_window_adapter::tracked::prepare_fold(aggregate, contract, control)
    }
}

impl PublicHllAggregate {
    fn add(
        &self,
        state: &mut PublicHllState,
        (array, row): (&ArrayRef, usize),
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        if row >= array.len() {
            return Err(invalid("HyperLogLog update row is out of bounds"));
        }
        if array.is_null(row) {
            return Ok(());
        }
        if self.input == HllInput::Digest {
            return state.merge(binary(array)?.value(row), control);
        }
        let value = match &mut state.value {
            Some(value) => value,
            slot => slot.insert(PublicHll::new(
                DEFAULT_BUCKET_COUNT,
                Arc::clone(&state.owner),
                control,
            )?),
        };
        match self.input {
            HllInput::Bigint => value.add_bigint(
                array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| invalid("approx_set BIGINT input has a foreign carrier"))?
                    .value(row),
                control,
            ),
            HllInput::Double => {
                let number = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| invalid("approx_set DOUBLE input has a foreign carrier"))?
                    .value(row);
                // Re-adding the same hash is idempotent. Only signed zeros
                // compare equal in SQL yet have different Airlift hashes.
                // Keep the first one's bits, just like the window key set.
                if self.contract.distinct() && number == 0.0 {
                    if state.seen_zero {
                        return Ok(());
                    }
                    state.seen_zero = true;
                }
                value.add_double(number, control)
            }
            HllInput::Varchar => {
                let bytes = array
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .map(|array| array.value(row))
                    .or_else(|| {
                        array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .map(|array| array.value(row))
                    })
                    .ok_or_else(|| invalid("approx_set VARCHAR input has a foreign carrier"))?;
                value.add_varchar(bytes.as_bytes(), control)
            }
            HllInput::Digest => Err(internal("merge reached the public HyperLogLog builder")),
        }
    }
}

impl PublicHllState {
    fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<PublicHllBytes>, KernelFailure> {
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
            Some(value) => value.merge_bytes(bytes, control),
            slot => {
                *slot = Some(PublicHll::from_bytes(
                    bytes,
                    Arc::clone(&self.owner),
                    control,
                )?);
                Ok(())
            }
        }
    }
}

fn binary(array: &ArrayRef) -> Result<&BinaryArray, KernelFailure> {
    array
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| invalid("HyperLogLog aggregate has a foreign Binary carrier"))
}

impl PreparedAggregateKernel for PublicHllAggregate {
    type State = PublicHllState;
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
            return Err(invalid(
                "HyperLogLog local stage changed its source binding",
            ));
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
            "HyperLogLog state requires its original allocation host",
        ))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        let owner =
            allocator.ok_or_else(|| invalid("HyperLogLog state lacks its allocation host"))?;
        Ok(PublicHllState {
            owner,
            value: None,
            seen_zero: false,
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
            return Err(invalid("HyperLogLog update differs from its checked call"));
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
        let [argument] = input.logical_arguments() else {
            return Err(invalid(
                "HyperLogLog aggregate requires one logical argument",
            ));
        };
        let row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("HyperLogLog update row is outside its selection"))?;
        self.add(
            state,
            (argument.array(), argument.value_row(ordinal, row)),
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
            || self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid("HyperLogLog merge differs from its checked call"));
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
            .ok_or_else(|| invalid("HyperLogLog merge row is outside its selection"))?;
        let source = input.state();
        let row = source.value_row(ordinal, selection_row);
        let values = binary(source.array())?;
        if row >= values.len() || values.is_null(row) {
            return Err(internal("HyperLogLog phase state is missing"));
        }
        match values.value(row) {
            [tag, 0] if *tag == self.input.state_tag() => Ok(()),
            [tag, 1, payload @ ..] if *tag == self.input.state_tag() => match &mut state.value {
                Some(value) => value.merge_state_bytes(payload, control),
                slot => {
                    *slot = Some(PublicHll::from_state_bytes(
                        payload,
                        Arc::clone(&state.owner),
                        control,
                    )?);
                    Ok(())
                }
            },
            _ => Err(internal("HyperLogLog phase state has a foreign envelope")),
        }
    }

    fn build_intermediate<'state, I>(
        &self,
        _: I,
        _: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        Err(invalid("HyperLogLog requires its original emission host"))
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
            .ok_or_else(|| invalid("HyperLogLog output lacks its allocation host"))?;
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
            .ok_or_else(|| invalid("HyperLogLog output lacks its allocation host"))?;
        self.build(states, host, false, control).map_err(Into::into)
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state.value.as_ref().map_or(0, PublicHll::retained_bytes)
    }
}
