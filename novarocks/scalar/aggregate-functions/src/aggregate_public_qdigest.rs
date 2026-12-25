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

//! SQL QDigest folds. A stage envelope carries the parameter, overload and
//! participation flag. Public values retain exactly the Airlift wire format.

mod modifiers;
mod window;

use crate::aggregate_basic_owner::Fold;
use crate::aggregate_digest_emit::emit;
use crate::aggregate_fold_window::observed;
use arrow_array::{Array, ArrayRef, BinaryArray, Float32Array, Float64Array, Int64Array};
use arrow_schema::DataType;
use modifiers::Modifiers;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator as Allocator;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::position_order::scratch;
use novarocks_functions::public_qdigest::{
    DEFAULT_ACCURACY, DEFAULT_WEIGHT, PublicQDigest, PublicQDigestBytes, double_to_sortable,
    real_to_sortable,
};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, PureCompileControl, ValueKind, ValueLogicalType,
};
use std::sync::Arc;

pub(super) const STATE_FORMAT: &str = "qdigest-airlift-451-envelope-v1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Operation {
    Build,
    Merge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Domain {
    Bigint,
    Real,
    Double,
}

impl Domain {
    fn input_type(self) -> DataType {
        match self {
            Self::Bigint => DataType::Int64,
            Self::Real => DataType::Float32,
            Self::Double => DataType::Float64,
        }
    }

    fn sortable(self, (array, row): Input<'_>) -> Result<i64, KernelFailure> {
        Ok(match self {
            Self::Bigint => read::<Int64Array>(array)?.value(row),
            Self::Real => real_to_sortable(read::<Float32Array>(array)?.value(row)),
            Self::Double => double_to_sortable(read::<Float64Array>(array)?.value(row)),
        })
    }
}

type Input<'a> = (&'a ArrayRef, usize);

fn read<T: Array + 'static>(array: &ArrayRef) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| invalid("QDigest input differs from its selected carrier"))
}

#[derive(Debug)]
pub(super) struct Kernel {
    contract: Arc<AggregateCallContract>,
    operation: Operation,
    domain: Domain,
    ordering: Arc<[(ExtremaOrder, AggregateOrderKey)]>,
}

pub(super) struct State {
    owner: Arc<dyn AggregateStateAllocator>,
    value: Option<PublicQDigest>,
    modifiers: Option<modifiers::Owned>,
}

impl Fold for Operation {
    type Kernel = Kernel;

    fn arity(self) -> usize {
        1
    }
    fn accepts_arity(self, arity: usize) -> bool {
        match self {
            Self::Build => (1..=3).contains(&arity),
            Self::Merge => arity == 1,
        }
    }
    fn supports_distinct(self) -> bool {
        self == Self::Build
    }
    fn supports_order(self) -> bool {
        true
    }

    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        work: &mut CompileCheckpoints<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Self::Kernel>, KernelFailure> {
        work.step().map_err(compile_failure)?;
        let output = contract.final_type();
        let domain = match output.logical_type() {
            ValueLogicalType::QDigestBigint => Domain::Bigint,
            ValueLogicalType::QDigestReal => Domain::Real,
            ValueLogicalType::QDigestDouble => Domain::Double,
            _ => {
                return Err(invalid(
                    "QDigest aggregate lacks its exact digest parameter",
                ));
            }
        };
        let arity = contract.call().logical_argument_count();
        let distinct = contract
            .state_interpretation()
            .map_or(contract.distinct(), |original| original.distinct);
        let ordered = !contract.order_keys().is_empty()
            || contract
                .state_interpretation()
                .is_some_and(|original| !original.order_keys.is_empty());
        if !self.accepts_arity(arity)
            || contract.logical_argument_types().len() != arity
            || output.data_type() != &DataType::Binary
            || !output.nullable()
            || (distinct && !self.supports_distinct())
            || ((ordered || distinct) && contract.phase() != AggregateKernelPhase::Single)
            || contract.merge_state().is_some_and(|binding| {
                let ty = &binding.intermediate_type;
                ty.value_type().kind() != &ValueKind::Binary
                    || ty.data_type() != &DataType::Binary
                    || ty.nullable()
            })
        {
            return Err(invalid(
                "QDigest aggregate has incompatible result or stage metadata",
            ));
        }
        let types = [domain.input_type(), DataType::Int64, DataType::Float64];
        for (input, expected) in contract.logical_argument_types().zip(types) {
            let valid = match self {
                Self::Merge => {
                    input.logical_type() == output.logical_type()
                        && input.data_type() == &DataType::Binary
                }
                Self::Build => {
                    matches!(input.value_type().kind(), ValueKind::Scalar(ty) if *ty == expected)
                        && input.data_type() == &expected
                }
            };
            if !valid {
                return Err(invalid(
                    "QDigest aggregate has a foreign argument declaration",
                ));
            }
        }
        let ordering = contract
            .order_argument_types()
            .zip(contract.order_keys())
            .map(|(input, key)| {
                let order = ExtremaOrder::prepare(input.value_type(), input.data_type(), || {
                    work.step().map_err(compile_failure)
                })?
                .ok_or_else(|| invalid("unsupported QDigest aggregate order key"))?;
                Ok::<_, KernelFailure>((order, *key))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Arc::new(Kernel {
            contract,
            operation: self,
            domain,
            ordering: ordering.into(),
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

enum Contribution<B> {
    Sample {
        value: i64,
        weight: i64,
        accuracy: f64,
    },
    Digest(B),
}

impl<B: AsRef<[u8]>> Contribution<B> {
    fn apply(
        &self,
        slot: &mut Option<PublicQDigest>,
        owner: &Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        match self {
            Self::Sample {
                value,
                weight,
                accuracy,
            } => {
                PublicQDigest::update(slot, *value, *weight, *accuracy, Arc::clone(owner), control)
            }
            Self::Digest(bytes) => {
                PublicQDigest::merge_public(slot, bytes.as_ref(), Arc::clone(owner), control)
            }
        }
    }
}

impl Kernel {
    fn state_tag(&self) -> u8 {
        let domain = match self.domain {
            Domain::Bigint => 0,
            Domain::Real => 1,
            Domain::Double => 2,
        };
        // 16..=27 cover each domain with three build signatures and one merge.
        let signature = match self.operation {
            Operation::Build => self.contract.call().logical_argument_count() as u8 - 1,
            Operation::Merge => 3,
        };
        16 + 4 * domain + signature
    }

    fn contribution<'a>(
        &self,
        mut args: impl Iterator<Item = Input<'a>>,
    ) -> Result<Option<Contribution<&'a [u8]>>, KernelFailure> {
        let (array, row) = args
            .next()
            .ok_or_else(|| invalid("QDigest value is missing"))?;
        if array.is_null(row) {
            return Ok(None);
        }
        if self.operation == Operation::Merge {
            return Ok(Some(Contribution::Digest(
                read::<BinaryArray>(array)?.value(row),
            )));
        }
        let weight = match args.next() {
            None => DEFAULT_WEIGHT,
            Some((a, r)) if a.is_null(r) => return Ok(None),
            Some((a, r)) => read::<Int64Array>(a)?.value(r),
        };
        let accuracy = match args.next() {
            None => DEFAULT_ACCURACY,
            Some((a, r)) if a.is_null(r) => return Ok(None),
            Some((a, r)) => read::<Float64Array>(a)?.value(r),
        };
        Ok(Some(Contribution::Sample {
            value: self.domain.sortable((array, row))?,
            weight,
            accuracy,
        }))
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
                let result = match &state.modifiers {
                    Some(modifiers) if !self.ordering.is_empty() => {
                        let value = modifiers.fold_in_order(self, host, &allocator, work)?;
                        value.as_ref().map(|v| v.serialize(control)).transpose()?
                    }
                    _ => state
                        .value
                        .as_ref()
                        .map(|v| v.serialize(control))
                        .transpose()?,
                };
                payloads.push(result);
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
        !self.contract.distinct() && self.ordering.is_empty()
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
            return Err(invalid("QDigest local stage changed its source binding"));
        }
        Ok(Arc::new(Self {
            contract,
            operation: self.operation,
            domain: self.domain,
            ordering: Arc::clone(&self.ordering),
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
            "QDigest state requires its original allocation host",
        ))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        let owner = allocator.ok_or_else(|| invalid("QDigest state lacks its allocation host"))?;
        Ok(State {
            owner,
            value: None,
            modifiers: None,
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
            return Err(invalid("QDigest update differs from its checked call"));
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
            .ok_or_else(|| invalid("QDigest update row is outside its selection"))?;
        let logical = input
            .logical_arguments()
            .iter()
            .map(|a| (a.array(), a.value_row(ordinal, row)));
        let Some(value) = self.contribution(logical)? else {
            return Ok(());
        };
        if self.contract.distinct() || !self.ordering.is_empty() {
            let modifiers = match &mut state.modifiers {
                Some(modifiers) => modifiers,
                slot => slot.insert(Modifiers::allocate(&state.owner)?),
            };
            let mut work = EvaluationCheckpoints::new(control);
            if self.contract.distinct() && !modifiers.admit(self.domain, &value, &mut work)? {
                return work.finish();
            }
            if !self.ordering.is_empty() {
                let order = input
                    .order_arguments()
                    .iter()
                    .map(|a| (a.array(), a.value_row(ordinal, row)));
                modifiers.append(
                    value,
                    order.zip(self.contract.order_argument_types()),
                    &mut work,
                )?;
                return work.finish();
            }
            work.finish()?;
        }
        value.apply(&mut state.value, &state.owner, control)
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
            return Err(invalid("QDigest merge differs from its checked call"));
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
            .ok_or_else(|| invalid("QDigest merge row is outside its selection"))?;
        let source = input.state();
        let row = source.value_row(ordinal, selection_row);
        let values = read::<BinaryArray>(source.array())?;
        if row >= values.len() || values.is_null(row) {
            return Err(internal("QDigest phase state is missing"));
        }
        match values.value(row) {
            [tag, 0] if *tag == self.state_tag() => Ok(()),
            [tag, 1, payload @ ..] if *tag == self.state_tag() => {
                let merge = match self.operation {
                    Operation::Build => PublicQDigest::merge_partial,
                    Operation::Merge => PublicQDigest::combine_public,
                };
                merge(&mut state.value, payload, Arc::clone(&state.owner), control)
            }
            _ => Err(internal("QDigest phase state has a foreign envelope")),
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
        Err(invalid("QDigest requires its original emission host"))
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
            .ok_or_else(|| invalid("QDigest output lacks its allocation host"))?;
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
            .ok_or_else(|| invalid("QDigest output lacks its allocation host"))?;
        self.build(states, host, false, control).map_err(Into::into)
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state
            .value
            .as_ref()
            .map_or(0, PublicQDigest::retained_bytes)
            + state
                .modifiers
                .as_deref()
                .map_or(0, Modifiers::retained_bytes)
    }
}
