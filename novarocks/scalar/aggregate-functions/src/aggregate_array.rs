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

//! Selected ARRAY family through its original tracked rows and output codec.
use super::aggregate_array_core::{
    self as core, ArrayAggConfig, ArrayAggState, BoundValues, DistinctValues,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::{RetainedOrder, ScalarWork};
use novarocks_functions::kernel_control::{
    KernelControlObservation, compile_failure, internal, invalid,
};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileCheckpoints, KeyRelation, ValueLogicalType, ValueTypeRef};
use novarocks_value_arrays::hash_eq::{KeyPreparationFailure, PreparedKeyOperations};
use std::sync::Arc;
#[derive(Debug, Clone, Copy)]
pub(super) enum Operation {
    Array,
    Distinct,
}
#[derive(Debug)]
pub(super) struct ArrayKernel {
    contract: Arc<AggregateCallContract>,
    ordering: Arc<[RetainedOrder]>,
    // From the original call. A merge does not repeat its DISTINCT flag, and
    // a window has already chosen its rows.
    distinct: Option<Arc<DistinctValues>>,
}
pub(super) struct Update<'a> {
    input: SelectedAggregateUpdateInput<'a, 'a>,
    distinct: Option<BoundValues<'a>>,
}
pub(super) struct Merge<'a> {
    input: SelectedAggregateMergeInput<'a, 'a>,
    distinct: Option<BoundValues<'a>>,
}
#[derive(Debug)]
pub(super) struct ArrayState {
    values: ArrayAggState,
    failed: bool,
}
impl ArrayState {
    fn latch_failure(&mut self) {
        self.failed = true;
        self.values.clear();
    }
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
impl ArrayKernel {
    pub(super) fn prepare(
        operation: Operation,
        contract: Arc<AggregateCallContract>,
        window: bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        let grouped_distinct = validate_contract(operation, &contract, window, work)?;
        work.flush().map_err(compile_failure)?;
        let ordering = RetainedOrder::for_call(&contract, work)?;
        work.flush().map_err(compile_failure)?;
        let distinct = if grouped_distinct || matches!(operation, Operation::Distinct) {
            let item = contract
                .final_type()
                .child_at(0)
                .ok_or_else(|| invalid("ARRAY aggregate result has no element type"))?;
            Some(Arc::new(if is_scalar_json(&item) {
                DistinctValues::Json
            } else {
                PreparedKeyOperations::prepare_observed(&item, KeyRelation::Identical, &mut |_| {
                    work.step()
                })
                .map(DistinctValues::Typed)
                .map_err(|cause| match cause {
                    KeyPreparationFailure::Caller(cause) => compile_failure(cause),
                    KeyPreparationFailure::Unsupported(_) => {
                        invalid("ARRAY aggregate DISTINCT requires a comparable argument")
                    }
                })?
            }))
        } else {
            None
        };
        Ok(Self {
            contract,
            ordering,
            distinct,
        })
    }
    fn config(&self) -> ArrayAggConfig<'_> {
        ArrayAggConfig {
            declaration: self
                .contract
                .final_type()
                .value_type()
                .child_type_at(0)
                .expect("validated ARRAY result"),
            ordering: &self.ordering,
            output_type: self.contract.final_type().data_type(),
            intermediate_type: self
                .contract
                .merge_state()
                .map(|state| state.intermediate_type.data_type()),
        }
    }
    fn output<'s, I: ExactSizeIterator<Item = &'s ArrayState>>(
        &self,
        states: I,
        intermediate: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        observed(control, |work| {
            let mut checked = Vec::new();
            checked
                .try_reserve_exact(states.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            for state in states {
                work.step()?;
                if state.failed {
                    return Err(KernelFailure::InstanceFailed);
                }
                checked.push(&state.values);
            }
            core::build_array(
                &self.config(),
                checked.into_iter(),
                intermediate,
                &mut ScalarWork::new(Some(work)),
            )
        })
    }
}
impl PreparedAggregateKernel for ArrayKernel {
    fn supports_local_stages(&self) -> bool {
        true
    }
    fn clone_for_local_phase(
        &self,
        contract: Arc<AggregateCallContract>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Arc<Self>, KernelFailure> {
        control
            .checkpoint(
                novarocks_scalar_types::CompilePhase::FunctionSpecialization,
                0,
            )
            .map_err(novarocks_functions::kernel_control::compile_failure)?;
        Ok(Arc::new(Self {
            contract,
            ordering: Arc::clone(&self.ordering),
            distinct: self.distinct.clone(),
        }))
    }
    type State = ArrayState;
    type PreparedUpdateBatch<'a> = Update<'a>;
    type PreparedMergeBatch<'a> = Merge<'a>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }
    fn retained_bytes(&self, state: &Self::State) -> usize {
        state.values.allocator.metadata_bytes() + state.values.retained_bytes()
    }
    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        Err(invalid(
            "allocation-tracked ARRAY aggregate requires a host allocator",
        ))
    }
    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        observed(control, |work| {
            let host = allocator.ok_or_else(|| {
                invalid("allocation-tracked ARRAY aggregate requires a host allocator")
            })?;
            work.step()?;
            Ok(ArrayState {
                values: ArrayAggState::new(HostAggregateAllocator::for_state(host)?),
                failed: false,
            })
        })
    }
    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        observed(control, |work| {
            work.step()?;
            if !std::ptr::eq(input.contract(), self.contract.as_ref())
                || !self.contract.phase().consumes_logical_arguments()
                || input.logical_arguments().len() != 1
                || input.order_arguments().len() != self.ordering.len()
            {
                return Err(invalid(
                    "ARRAY aggregate update differs from its exact phase or channels",
                ));
            }
            let distinct = self
                .distinct
                .as_ref()
                .map(|values| values.bind(input.logical_arguments()[0].array(), work))
                .transpose()?;
            Ok(Update { input, distinct })
        })
    }
    fn update_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if state.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work| {
            let Update { input, distinct } = input;
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("ARRAY aggregate selected ordinal is out of bounds"))?;
            for argument in input
                .logical_arguments()
                .iter()
                .chain(input.order_arguments())
            {
                work.step()?;
                if argument.value_row(ordinal, row) >= argument.array().len() {
                    return Err(internal(
                        "ARRAY aggregate selected address is out of bounds",
                    ));
                }
            }
            let logical = input.logical_arguments();
            let order = input.order_arguments();
            let addresses = (0..logical.len() + order.len()).map(|index| {
                let argument = if index < logical.len() {
                    &logical[index]
                } else {
                    &order[index - logical.len()]
                };
                (argument.array(), argument.value_row(ordinal, row))
            });
            core::update_row(
                &mut state.values,
                &self.config(),
                distinct.as_ref(),
                addresses,
                work,
            )
        });
        if result.is_err() {
            state.latch_failure()
        }
        result
    }
    fn prepare_merge<'a>(
        &'a self,
        input: SelectedAggregateMergeInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        observed(control, |work| {
            work.step()?;
            if !std::ptr::eq(input.contract(), self.contract.as_ref())
                || self.contract.phase().consumes_logical_arguments()
            {
                return Err(invalid(
                    "ARRAY aggregate merge differs from its exact phase or channels",
                ));
            }
            let (list, _) = core::merge_input_list_array(input.state().array())
                .map_err(KernelFailure::from_domain)?;
            let distinct = self
                .distinct
                .as_ref()
                .map(|values| values.bind(list.values(), work))
                .transpose()?;
            Ok(Merge { input, distinct })
        })
    }
    fn merge_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if state.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work| {
            let Merge { input, distinct } = input;
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("ARRAY aggregate merge ordinal is out of bounds"))?;
            work.step()?;
            let argument = input.state();
            let address = argument.value_row(ordinal, row);
            if address >= argument.array().len() {
                return Err(internal("ARRAY aggregate merge address is out of bounds"));
            }
            core::merge_row(
                &mut state.values,
                &self.config(),
                distinct.as_ref(),
                argument.array(),
                address,
                work,
            )
        });
        if result.is_err() {
            state.latch_failure()
        }
        result
    }
    fn build_intermediate<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        self.output(states, true, control)
    }
    fn build_final<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        self.output(states, false, control)
    }
}
pub(super) fn supported<E>(
    ty: &DataType,
    json_payload: Option<&ValueTypeRef>,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<bool, E> {
    observe()?;
    let child = |index| json_payload.and_then(|value| value.child_type_at(index));
    Ok(match ty {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::Utf8View
        | DataType::Date32
        | DataType::Timestamp(..)
        | DataType::Decimal128(..) => true,
        DataType::LargeBinary => {
            json_payload.and_then(ValueTypeRef::domain) == Some(ValueLogicalType::Json)
        }
        DataType::FixedSizeBinary(16) => true,
        DataType::List(item) => supported(item.data_type(), child(0), observe)?,
        DataType::Struct(fields) => {
            let mut all = !fields.is_empty();
            for (index, field) in fields.iter().enumerate() {
                all &= supported(field.data_type(), child(index), observe)?;
            }
            all
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(fields) = entries.data_type() {
                fields.len() == 2
                    && supported(fields[0].data_type(), child(0), observe)?
                    && supported(fields[1].data_type(), child(1), observe)?
            } else {
                false
            }
        }
        _ => false,
    })
}
pub(super) fn supports_argument<E>(
    operation: Operation,
    grouped_distinct: bool,
    ordinal: usize,
    value: &FunctionValueType,
    step: &mut impl FnMut() -> Result<(), E>,
) -> Result<bool, E> {
    if ordinal != 0 {
        return RetainedOrder::supports(value, step);
    }
    let json_payload = matches!(operation, Operation::Array).then_some(value.value_type());
    if !supported(value.data_type(), json_payload, step)? {
        return Ok(false);
    }
    // A distinct value must also be comparable. A scalar JSON document has its
    // own canonical key, while JSON inside a container has none here.
    let distinct = grouped_distinct || matches!(operation, Operation::Distinct);
    Ok(!distinct
        || is_scalar_json(value)
        || KeyRelation::Identical
            .validate_type_observed(value.value_type(), |_| step())?
            .is_ok())
}

pub(super) fn is_scalar_json(value: &FunctionValueType) -> bool {
    value.logical_type() == ValueLogicalType::Json && value.data_type() == &DataType::LargeBinary
}

/// Return whether this grouped call selects distinct values itself.
fn validate_contract(
    operation: Operation,
    contract: &AggregateCallContract,
    window: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    let arguments = &contract.call().selected().argument_types;
    if contract.call().logical_argument_count() != 1 || arguments.is_empty() {
        return Err(invalid(
            "ARRAY aggregate requires exactly one logical value channel",
        ));
    }
    let (distinct, order_count) = if let Some(receipt) = contract.state_interpretation() {
        (receipt.distinct, receipt.order_keys.len())
    } else if contract.merge_state().is_none() {
        (contract.distinct(), contract.order_keys().len())
    } else {
        return Err(invalid(
            "ARRAY aggregate requires its original state interpretation facts",
        ));
    };
    let grouped_distinct = distinct && !window;
    if order_count != arguments.len() - 1 {
        return Err(invalid(
            "ARRAY aggregate state interpretation has a different channel shape",
        ));
    }
    for (index, arg) in arguments.iter().enumerate() {
        let FunctionArgumentType::Value(value) = arg else {
            return Err(invalid("ARRAY aggregate requires canonical value channels"));
        };
        // JSON payloads may cross ordinary or window stages. Key channels
        // still require the exact domain their DISTINCT and order readers use.
        if !supports_argument(operation, grouped_distinct, index, value, &mut || {
            work.step().map_err(compile_failure)
        })? {
            return Err(invalid(&format!(
                "{} has no installed ARRAY input profile for {:?}",
                contract.call().function_id().as_str(),
                value.data_type()
            )));
        }
    }
    let FunctionArgumentType::Value(value) = &arguments[0] else {
        unreachable!("validated value")
    };
    if grouped_distinct && is_scalar_json(value) && order_count != 0 {
        return Err(invalid(
            "ARRAY_AGG DISTINCT JSON has no function ORDER BY profile",
        ));
    }
    let DataType::List(item) = contract.final_type().data_type() else {
        return Err(invalid(
            "ARRAY aggregate selected result must be its exact nullable List profile",
        ));
    };
    let expected_item = value.data_type();
    if item.data_type() != expected_item || !contract.final_type().nullable() {
        return Err(invalid(
            "ARRAY aggregate selected result or state differs from its exact nullable profile",
        ));
    }
    let Some(state) = contract.merge_state() else {
        validate_full_selected_types(operation, arguments, contract.final_type(), None, work)?;
        return Ok(grouped_distinct);
    };
    if !state.intermediate_type.nullable() {
        return Err(invalid("ARRAY aggregate state must be nullable"));
    }
    let intermediate = state.intermediate_type.data_type();
    if arguments.len() == 1 {
        let DataType::List(state_item) = intermediate else {
            return Err(invalid("ARRAY aggregate plain state must be List"));
        };
        if state_item.data_type() != expected_item {
            return Err(invalid(
                "ARRAY aggregate state item differs from its original source",
            ));
        }
    } else {
        let DataType::Struct(fields) = intermediate else {
            return Err(invalid(
                "ARRAY aggregate ordered state must be Struct<List>",
            ));
        };
        if fields.len() != arguments.len() {
            return Err(invalid(
                "ARRAY aggregate ordered state has a different channel shape",
            ));
        }
        for (field, arg) in fields.iter().zip(arguments) {
            work.step().map_err(compile_failure)?;
            let (DataType::List(item), FunctionArgumentType::Value(value)) =
                (field.data_type(), arg)
            else {
                return Err(invalid(
                    "ARRAY aggregate ordered state channel must be List",
                ));
            };
            if item.data_type() != value.data_type() {
                return Err(invalid(
                    "ARRAY aggregate ordered state channel differs from its original source",
                ));
            }
        }
    }
    validate_full_selected_types(
        operation,
        arguments,
        contract.final_type(),
        Some(&state.intermediate_type),
        work,
    )?;
    Ok(grouped_distinct)
}
fn validate_full_selected_types(
    operation: Operation,
    arguments: &[FunctionArgumentType],
    output: &FunctionValueType,
    state: Option<&FunctionValueType>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    let name = match operation {
        Operation::Array => "array_agg",
        Operation::Distinct => "array_agg_distinct",
    };
    let valid = crate::aggregate_types::matches_selected_array_types_observed(
        name, arguments, output, state, work,
    )
    .map_err(|error| match error {
        FunctionBindingError::Control(cause) => compile_failure(cause),
        _ => invalid("ARRAY aggregate original full signature inference failed"),
    })?;
    if !valid {
        return Err(invalid(
            "ARRAY aggregate selected output or state differs from its original full signature",
        ));
    }
    Ok(())
}
#[cfg(test)]
#[path = "aggregate_array_failure_tests.rs"]
mod failure_tests;
