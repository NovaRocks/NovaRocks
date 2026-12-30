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

//! Selected COUNT DISTINCT through the original family computation and codec.
use super::aggregate_count_distinct_core::{
    self as core, CountBuffer, CountDistinctState, SelectedCountKey, TrackedCountReader,
    VariantDistinctState,
};
use allocator_api2::vec::Vec as HostVec;
use arrow_array::{Array, ArrayRef, BinaryArray, LargeBinaryArray, builder::Int64Builder};
use arrow_schema::DataType;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::{ScalarStateAllocator, ScalarWork};
use novarocks_functions::json_canonical::normalize_json_key_in;
use novarocks_functions::kernel_control::{
    KernelControlObservation, compile_failure, internal, invalid,
};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, KeyRelation, ValueKind, ValueLogicalType, ValueTypeRef,
};
use novarocks_value_arrays::{
    ValueError, ValueFailure,
    hash_eq::{KeyPreparationFailure, KeyRows, PreparedKeyOperations},
};
use std::sync::Arc;

pub(super) const LEGACY_STATE_FORMAT: &str = "novarocks/multi_distinct_count/state-v1";
pub(super) const VARIANT_STATE_FORMAT: &str = "novarocks/multi_distinct_count/variant-key-state-v1";

#[derive(Debug)]
pub(super) struct CountDistinctKernel {
    pub(super) contract: Arc<AggregateCallContract>,
    pub(super) variant_keys: Option<Arc<[PreparedKeyOperations]>>,
}

#[derive(Debug)]
enum CountValues {
    Binary(CountDistinctState<HostAggregateAllocator>),
    Variant(VariantDistinctState<HostAggregateAllocator>),
}

impl CountValues {
    fn allocator(&self) -> &HostAggregateAllocator {
        match self {
            Self::Binary(values) => &values.allocator,
            Self::Variant(values) => &values.allocator,
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        match self {
            Self::Binary(values) => values.len(),
            Self::Variant(values) => values.len(),
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Binary(values) => values.clear(),
            Self::Variant(values) => values.clear(),
        }
    }
}
#[derive(Debug)]
pub(super) struct CountState {
    values: CountValues,
    failed: bool,
}
impl CountState {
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
impl PreparedAggregateKernel for CountDistinctKernel {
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
        if !Arc::ptr_eq(contract.call(), self.contract.call()) {
            return Err(invalid(
                "COUNT DISTINCT local stage changed its exact source binding",
            ));
        }
        Ok(Arc::new(Self {
            contract,
            variant_keys: self.variant_keys.clone(),
        }))
    }
    type State = CountState;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }
    fn retained_bytes(&self, state: &Self::State) -> usize {
        let payload = match &state.values {
            CountValues::Binary(values) => values.retained_bytes(),
            CountValues::Variant(values) => values.retained_bytes(),
        };
        state.values.allocator().metadata_bytes() + payload
    }
    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        Err(invalid(
            "allocation-tracked COUNT DISTINCT requires a host allocator",
        ))
    }
    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        observed(control, |work| {
            let host = allocator.ok_or_else(|| {
                invalid("allocation-tracked COUNT DISTINCT requires a host allocator")
            })?;
            work.step()?;
            let allocator = HostAggregateAllocator::for_state(host)?;
            let values = if self.variant_keys.is_some() {
                CountValues::Variant(VariantDistinctState::new(allocator))
            } else {
                CountValues::Binary(CountDistinctState::new(allocator))
            };
            Ok(CountState {
                values,
                failed: false,
            })
        })
    }
    fn prepare_update<'a>(
        &'a self,
        input: Self::PreparedUpdateBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        observed(control, |work| {
            let valid = std::ptr::eq(input.contract(), self.contract.as_ref())
                && self.contract.phase().consumes_logical_arguments()
                && input.logical_arguments().len() == self.contract.logical_argument_types().len()
                && !input.logical_arguments().is_empty()
                && input.order_arguments().is_empty();
            work.step()?;
            if !valid {
                return Err(invalid(
                    "COUNT DISTINCT update differs from its exact phase or channels",
                ));
            }
            Ok(input)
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
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("COUNT DISTINCT selected ordinal is out of bounds"))?;
            work.step()?;
            let values = match (&mut state.values, &self.variant_keys) {
                (CountValues::Variant(values), Some(keys)) => {
                    return update_variant(values, keys, input, ordinal, row, work);
                }
                (CountValues::Binary(values), None) => values,
                _ => return Err(internal("COUNT DISTINCT state has a foreign key profile")),
            };
            let allocator = values.allocator.clone();

            if json_source(&self.contract) {
                let argument = &input.logical_arguments()[0];
                let address = argument.value_row(ordinal, row);
                let array = argument
                    .array()
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .ok_or_else(|| internal("COUNT DISTINCT JSON carrier is not LargeBinary"))?;
                if address >= array.len() {
                    return Err(internal("COUNT DISTINCT JSON address is out of bounds"));
                }
                if !array.is_null(address) {
                    work.flush()?;
                    let key =
                        normalize_json_key_in(array.value(address), allocator, work.control())?;
                    values.insert_with_work(key.as_bytes(), &mut ScalarWork::new(Some(work)))?;
                }
                return Ok(());
            }
            let buffer = SelectedCountKey::new(allocator.clone());
            let key = if input.logical_arguments().len() == 1 {
                let argument = &input.logical_arguments()[0];
                let address = argument.value_row(ordinal, row);
                if address >= argument.array().len() {
                    return Err(internal("COUNT DISTINCT selected address is out of bounds"));
                }
                core::encode_row(
                    argument.array(),
                    address,
                    &TrackedCountReader(&allocator),
                    buffer,
                    &mut ScalarWork::new(Some(work)),
                )?
            } else {
                let mut arguments = HostVec::new_in(allocator.clone());
                allocator.try_reserve_operation("reserve distinct tuple arguments", || {
                    arguments.try_reserve_exact(input.logical_arguments().len())
                })?;
                for argument in input.logical_arguments() {
                    let address = argument.value_row(ordinal, row);
                    work.step()?;
                    if address >= argument.array().len() {
                        return Err(internal("COUNT DISTINCT tuple address is out of bounds"));
                    }
                    arguments.push((argument.array(), address));
                }
                core::encode_tuple(
                    &arguments,
                    &allocator,
                    buffer,
                    &mut ScalarWork::new(Some(work)),
                )?
            };
            if let Some(key) = key {
                values.insert_with_work(key.bytes(), &mut ScalarWork::new(Some(work)))?;
            }
            Ok(())
        });
        if result.is_err() {
            state.latch_failure();
        }
        result
    }
    fn prepare_merge<'a>(
        &'a self,
        input: Self::PreparedMergeBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        observed(control, |work| {
            let valid = std::ptr::eq(input.contract(), self.contract.as_ref())
                && !self.contract.phase().consumes_logical_arguments()
                && input.state().array().as_any().is::<BinaryArray>();
            work.step()?;
            if !valid {
                return Err(invalid(
                    "COUNT DISTINCT merge differs from its exact phase or Binary state",
                ));
            }
            Ok(input)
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
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("COUNT DISTINCT merge ordinal is out of bounds"))?;
            work.step()?;
            let argument = input.state();
            let address = argument.value_row(ordinal, row);
            let array = argument
                .array()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| internal("COUNT DISTINCT merge carrier is not BinaryArray"))?;
            if address >= array.len() {
                return Err(internal("COUNT DISTINCT merge address is out of bounds"));
            }
            if array.is_null(address) {
                return Ok(());
            }
            let bytes = array.value(address);
            let mut work = ScalarWork::new(Some(work));
            match (&mut state.values, &self.variant_keys) {
                (CountValues::Variant(values), Some(_)) => values.merge(bytes, &mut work),
                (CountValues::Binary(values), None) => {
                    let decoded = HostVec::<HostVec<u8, _>, _>::new_in(values.allocator.clone());
                    let decoded = core::deserialize_set(bytes, decoded, &mut work)?;
                    core::merge_decoded(values, decoded, &mut work)
                }
                _ => Err(internal("COUNT DISTINCT state has a foreign key profile")),
            }
        });
        if result.is_err() {
            state.latch_failure();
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
        observed(control, |work| {
            let expected = states.len();
            let mut builder = novarocks_functions::aggregate_scalar::BinaryResultBuilder::new();
            let mut count = 0;
            for state in states {
                if count == expected {
                    return Err(internal(
                        "COUNT DISTINCT state iterator exceeded its extent",
                    ));
                }
                if state.failed {
                    return Err(KernelFailure::InstanceFailed);
                }
                let scratch = HostVec::<u8, _>::new_in(state.values.allocator().clone());
                let mut checkpoint = ScalarWork::new(Some(work));
                let buffer = match (&state.values, &self.variant_keys) {
                    (CountValues::Variant(values), Some(_)) => {
                        values.serialize(scratch, &mut checkpoint)?
                    }
                    (CountValues::Binary(values), None) => {
                        core::serialize_set(values, scratch, &mut checkpoint)?
                    }
                    _ => return Err(internal("COUNT DISTINCT state has a foreign key profile")),
                };
                work.flush()?;
                builder.append_value(buffer.bytes())?;
                work.flush()?;
                count += 1;
                work.step()?;
            }
            if count != expected {
                return Err(internal(
                    "COUNT DISTINCT state iterator shortened its extent",
                ));
            }
            work.flush()?;
            let array = Arc::new(builder.finish()?);
            work.flush()?;
            Ok(array as ArrayRef)
        })
    }
    fn build_final<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        observed(control, |work| {
            let expected = states.len();
            let mut builder = Int64Builder::new();
            let mut count = 0;
            for state in states {
                if count == expected {
                    return Err(internal(
                        "COUNT DISTINCT state iterator exceeded its extent",
                    ));
                }
                if state.failed {
                    return Err(KernelFailure::InstanceFailed);
                }
                work.step()?;
                let cardinality = match (&state.values, &self.variant_keys) {
                    (CountValues::Variant(values), Some(_)) => values.count()?,
                    (CountValues::Binary(values), None) => core::finalize_count(values)?,
                    _ => return Err(internal("COUNT DISTINCT state has a foreign key profile")),
                };
                builder.append_value(cardinality);
                count += 1;
            }
            if count != expected {
                return Err(internal(
                    "COUNT DISTINCT state iterator shortened its extent",
                ));
            }
            work.flush()?;
            let array = Arc::new(builder.finish());
            work.flush()?;
            Ok(array as ArrayRef)
        })
    }
}
fn update_variant(
    values: &mut VariantDistinctState<HostAggregateAllocator>,
    keys: &[PreparedKeyOperations],
    input: &SelectedAggregateUpdateInput<'_, '_>,
    ordinal: usize,
    row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    // The logical arguments have already been evaluated by their owner. Root
    // NULLs are excluded, including any NULL channel of a variadic DISTINCT.
    for argument in input.logical_arguments() {
        let array = argument.array();
        let address = argument.value_row(ordinal, row);
        work.step()?;
        if address >= array.len() {
            return Err(internal("COUNT DISTINCT Variant address is out of bounds"));
        }
        if array.is_null(address) {
            return Ok(());
        }
    }
    let allocator = values.allocator.clone();
    let mut key = HostVec::new_in(allocator.clone());
    let mut matchable = true;
    for (argument, operations) in input.logical_arguments().iter().zip(keys) {
        let address = argument.value_row(ordinal, row);
        let mut observe = |units| {
            for _ in 0..units {
                work.step()?;
            }
            Ok(())
        };
        let bound = operations
            .bind_observed(
                argument.array(),
                KeyRows::Range(address..address + 1),
                &mut observe,
            )
            .map_err(|cause| key_failure(&allocator, cause))?;
        matchable &= operations
            .write_key_with_variant(
                &bound,
                address,
                &allocator,
                &mut observe,
                &mut |value, work, emit| {
                    novarocks_functions::variant_value::relation::write_key_parts_in(
                        value, &allocator, work, emit,
                    )
                },
                &mut |bytes| {
                    allocator
                        .try_reserve_operation("reserve Variant distinct key scratch", || {
                            key.try_reserve(bytes.len())
                        })
                        .map_err(ValueFailure::Caller)?;
                    key.extend_from_slice(bytes);
                    Ok(())
                },
            )
            .map_err(|cause| key_failure(&allocator, cause))?;
    }
    if matchable {
        values.insert_owned(key, &mut ScalarWork::new(Some(work)))
    } else {
        values.add_independent(1)
    }
}

fn key_failure(
    allocator: &HostAggregateAllocator,
    failure: ValueFailure<KernelFailure>,
) -> KernelFailure {
    match failure {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(value @ ValueError::Allocator { .. }) => allocator
            .take_recorded_failure()
            .unwrap_or_else(|| KernelFailure::from_domain(value)),
        ValueFailure::Value(value) => KernelFailure::from_domain(value),
    }
}

pub(super) fn contains_variant(
    ty: &ValueTypeRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, novarocks_scalar_types::CompileControlError> {
    work.step()?;
    if matches!(ty.kind(), ValueKind::Nominal(ValueLogicalType::Variant)) {
        return Ok(true);
    }
    for index in 0..ty.child_count() {
        if contains_variant(ty.child_type_at(index).expect("declared child"), work)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn supports_variant_count<E>(
    source: &FunctionValueType,
    tuple: bool,
    observe: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    // MAP values can occur inside the original composite or tuple profiles.
    // A scalar MAP argument had no installed DISTINCT count kernel.
    if !tuple && matches!(source.value_type().kind(), ValueKind::Map { .. }) {
        return Ok(false);
    }
    Ok(KeyRelation::Identical
        .validate_with_variant_leaves_observed(source.value_type(), true, observe)?
        .is_ok())
}

fn nominal_key_supported(domain: ValueLogicalType, ty: &DataType, nested: bool) -> bool {
    match domain {
        ValueLogicalType::Color => matches!(ty, DataType::Int32),
        ValueLogicalType::IpAddress => matches!(ty, DataType::FixedSizeBinary(16)),
        ValueLogicalType::LargeInt => nested && matches!(ty, DataType::FixedSizeBinary(16)),
        _ => false,
    }
}

fn nested_supported(
    semantic: &novarocks_scalar_types::ValueTypeRef,
    ty: &DataType,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    work.step().map_err(compile_failure)?;
    if let Some(domain) = semantic.domain() {
        return Ok(nominal_key_supported(domain, ty, true));
    }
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
        | DataType::Binary
        | DataType::BinaryView
        | DataType::LargeBinary
        | DataType::Date32
        | DataType::Timestamp(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..)
        | DataType::FixedSizeBinary(16) => true,
        DataType::List(item) => match semantic.child_type_at(0) {
            Some(child) => nested_supported(child, item.data_type(), work)?,
            None => false,
        },
        DataType::Struct(fields) => {
            for (index, field) in fields.iter().enumerate() {
                let Some(child) = semantic.child_type_at(index) else {
                    return Ok(false);
                };
                if !nested_supported(child, field.data_type(), work)? {
                    return Ok(false);
                }
            }
            true
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return Ok(false);
            };
            if fields.len() != 2 {
                return Ok(false);
            }
            for (index, field) in fields.iter().enumerate() {
                let Some(child) = semantic.child_type_at(index) else {
                    return Ok(false);
                };
                if !nested_supported(child, field.data_type(), work)? {
                    return Ok(false);
                }
            }
            true
        }
        _ => false,
    })
}
fn json_source(contract: &AggregateCallContract) -> bool {
    let [FunctionArgumentType::Value(value)] = contract.call().selected().argument_types.as_ref()
    else {
        return false;
    };
    value.logical_type() == ValueLogicalType::Json && value.data_type() == &DataType::LargeBinary
}

pub(super) fn validate_contract(
    contract: &AggregateCallContract,
    meaning: Option<AggregateSemantics>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Arc<[PreparedKeyOperations]>>, KernelFailure> {
    let selected = contract.call().selected();
    if selected.argument_types.is_empty() {
        return Err(invalid("COUNT DISTINCT requires value arguments"));
    }
    let variant = match (meaning, contract.state_format().as_str()) {
        (Some(AggregateSemantics::DistinctCount), LEGACY_STATE_FORMAT) => false,
        (Some(AggregateSemantics::VariantDistinctCount), VARIANT_STATE_FORMAT) => true,
        _ => {
            return Err(invalid(
                "COUNT DISTINCT has a foreign overload or state format",
            ));
        }
    };
    let mut variant_keys = Vec::new();
    let mut has_variant = false;
    let tuple = selected.argument_types.len() > 1;
    // The exact selected source participates in the producer/consumer state
    // identity. The existing length-prefixed set codec carries either domain.
    for source in &selected.argument_types {
        let FunctionArgumentType::Value(source) = source else {
            return Err(invalid("COUNT DISTINCT requires canonical value arguments"));
        };
        if !variant && json_source(contract) {
            work.step().map_err(compile_failure)?;
            continue;
        }
        let contains_variant =
            contains_variant(source.value_type(), work).map_err(compile_failure)?;
        has_variant |= contains_variant;
        if variant {
            if !supports_variant_count(source, tuple, |_| work.step()).map_err(compile_failure)? {
                return Err(invalid(
                    "COUNT DISTINCT has no installed Variant key for this source",
                ));
            }
            let operations = PreparedKeyOperations::prepare_with_variant_leaves_observed(
                source,
                KeyRelation::Identical,
                true,
                &mut |_| work.step(),
            )
            .map_err(|cause| match cause {
                KeyPreparationFailure::Caller(cause) => compile_failure(cause),
                KeyPreparationFailure::Unsupported(_) => {
                    invalid("COUNT DISTINCT Variant source has a foreign key declaration")
                }
            })?;
            variant_keys.push(operations);
            continue;
        }
        if contains_variant {
            return Err(invalid(
                "COUNT DISTINCT Variant source uses the ordinary byte set",
            ));
        }
        if source.logical_type() != ValueLogicalType::Physical
            && !nominal_key_supported(source.logical_type(), source.data_type(), tuple)
        {
            return Err(invalid(
                "COUNT DISTINCT source has an unsupported logical identity",
            ));
        }
        let supported = if tuple {
            nested_supported(source.value_type(), source.data_type(), work)?
        } else {
            match source.data_type() {
                DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Boolean
                | DataType::Utf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::BinaryView
                | DataType::Date32
                | DataType::Timestamp(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..) => {
                    work.step().map_err(compile_failure)?;
                    true
                }
                // Only an admitted nominal domain gives these bytes a key.
                DataType::FixedSizeBinary(16) => {
                    work.step().map_err(compile_failure)?;
                    source.logical_type() != ValueLogicalType::Physical
                }
                ty @ (DataType::List(_) | DataType::Struct(_)) => {
                    nested_supported(source.value_type(), ty, work)?
                }
                _ => false,
            }
        };
        if !supported {
            return Err(invalid(&format!(
                "COUNT DISTINCT has no installed input profile for {:?}",
                source
            )));
        }
    }
    if variant != has_variant {
        return Err(invalid(
            "COUNT DISTINCT state format differs from its full source domain",
        ));
    }
    let FunctionResultType::Scalar(output) = &selected.result_type else {
        return Err(invalid("COUNT DISTINCT requires a scalar result"));
    };
    if output.logical_type() != ValueLogicalType::Physical
        || output.nullable()
        || output.data_type() != &DataType::Int64
        || contract.intermediate_type().logical_type() != ValueLogicalType::Physical
        || contract.intermediate_type().data_type() != &DataType::Binary
    {
        return Err(invalid(
            "COUNT DISTINCT result or intermediate domain differs from its owner",
        ));
    }
    Ok(variant.then(|| variant_keys.into()))
}

#[cfg(test)]
#[path = "aggregate_count_distinct_failure_tests.rs"]
mod failure_tests;
