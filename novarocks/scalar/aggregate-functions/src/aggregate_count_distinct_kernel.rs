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

//! COUNT DISTINCT over its one argument. The shared set decides which rows
//! contribute, and the binding picks how keys are read and exchanged.
use super::aggregate_count_distinct_core::{CountWire, count};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, PrimitiveArray, builder::Int64Builder,
    downcast_primitive_array,
};
use arrow_schema::DataType;
use novarocks_functions::aggregate_distinct_key::{Bound, DistinctKeys, prepare};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::BinaryResultBuilder;
use novarocks_functions::kernel_control::{
    KernelControlObservation, compile_failure, internal, invalid,
};
use novarocks_functions::kernel_input::{EvaluationCheckpoints, logical_is_null};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CharacterType, CompileCheckpoints, KeyLeaf, KeyRelation, ValueKind, ValueLogicalType,
    ValueTypeRef, key_character_bytes_observed, key_leaf_with_json,
};
use novarocks_value_arrays::{ByteLayout, access::ByteSource, hash_eq::PreparedKeyOperations};
use std::sync::Arc;

pub(super) const PLAIN_STATE_FORMAT: &str = "novarocks/multi_distinct_count/state-v1";
pub(super) const VARIANT_STATE_FORMAT: &str = "novarocks/multi_distinct_count/variant-key-state-v1";

#[derive(Debug)]
pub(super) struct CountDistinctKernel {
    contract: Arc<AggregateCallContract>,
    key: Arc<CountKey>,
}

impl CountDistinctKernel {
    pub(super) fn new(contract: Arc<AggregateCallContract>, key: CountKey) -> Self {
        Self {
            contract,
            key: Arc::new(key),
        }
    }
}

/// Everything the original declaration fixes about one call's keys. All local
/// and distributed phases share it, so their key bytes always agree.
#[derive(Debug)]
pub(super) struct CountKey {
    operations: PreparedKeyOperations,
    read: KeyRead,
    wire: CountWire,
}

/// Integers, decimals and bytes already are their own keys. CHAR only drops
/// its padding. Every other type, floating point included, needs the
/// canonical writer.
#[derive(Clone, Copy, Debug)]
enum KeyRead {
    FixedWidth,
    Bytes(ByteLayout, Option<CharacterType>),
    Written,
}

pub(super) struct Update<'a> {
    input: SelectedAggregateUpdateInput<'a, 'a>,
    keys: BoundKeys<'a>,
}

enum BoundKeys<'a> {
    FixedWidth { values: &'a [u8], width: usize },
    Bytes(ByteSource<'a>, Option<CharacterType>),
    Written(Bound<'a>),
}

impl CountKey {
    fn bind<'a>(
        &'a self,
        array: &'a ArrayRef,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<BoundKeys<'a>, KernelFailure> {
        Ok(match self.read {
            KeyRead::FixedWidth => {
                let (values, width) = fixed_width(array)
                    .ok_or_else(|| internal("COUNT DISTINCT key carrier is not fixed width"))?;
                BoundKeys::FixedWidth { values, width }
            }
            KeyRead::Bytes(layout, character) => {
                let dictionary = match array.data_type() {
                    DataType::Dictionary(_, values) => ByteLayout::from_data_type(values),
                    _ => None,
                };
                let values = ByteSource::parse(array, layout, dictionary);
                BoundKeys::Bytes(values.map_err(KernelFailure::from_domain)?, character)
            }
            KeyRead::Written => BoundKeys::Written(Bound::bind(&self.operations, array, work)?),
        })
    }
}

fn fixed_width(array: &ArrayRef) -> Option<(&[u8], usize)> {
    fn values<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>) -> (&[u8], usize) {
        (array.values().inner().as_slice(), size_of::<T::Native>())
    }
    downcast_primitive_array!(
        array => Some(values(array)),
        _ => None
    )
}

#[derive(Debug)]
pub(super) struct CountState {
    keys: DistinctKeys,
    failed: bool,
}
impl CountState {
    fn latch_failure(&mut self) {
        self.failed = true;
        self.keys = DistinctKeys::new(self.keys.allocator().clone());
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
            .map_err(compile_failure)?;
        if !Arc::ptr_eq(contract.call(), self.contract.call()) {
            return Err(invalid(
                "COUNT DISTINCT local stage changed its exact source binding",
            ));
        }
        Ok(Arc::new(Self {
            contract,
            key: self.key.clone(),
        }))
    }
    type State = CountState;
    type PreparedUpdateBatch<'a> = Update<'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }
    fn retained_bytes(&self, state: &Self::State) -> usize {
        state.keys.allocator().metadata_bytes() + state.keys.retained_bytes()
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
            Ok(CountState {
                keys: DistinctKeys::new(allocator),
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
            let valid = std::ptr::eq(input.contract(), self.contract.as_ref())
                && self.contract.phase().consumes_logical_arguments()
                && input.logical_arguments().len() == 1
                && input.order_arguments().is_empty();
            work.step()?;
            if !valid {
                return Err(invalid(
                    "COUNT DISTINCT update differs from its exact phase or channels",
                ));
            }
            let keys = self.key.bind(input.logical_arguments()[0].array(), work)?;
            Ok(Update { input, keys })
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
                .input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("COUNT DISTINCT selected ordinal is out of bounds"))?;
            let argument = &input.input.logical_arguments()[0];
            let row = argument.value_row(ordinal, row);
            // Only a wholly absent argument is skipped. A row or array that
            // merely contains NULL is a value of its own.
            if logical_is_null(argument.array().as_ref(), row, 1, work)? {
                return Ok(());
            }
            match &input.keys {
                BoundKeys::FixedWidth { values, width } => {
                    state.keys.insert(&values[row * width..][..*width], work)?;
                }
                BoundKeys::Bytes(values, character) => {
                    let value = values
                        .value(row)
                        .map_err(KernelFailure::from_domain)?
                        .ok_or_else(|| internal("COUNT DISTINCT reached a NULL key"))?;
                    let value = match *character {
                        Some(character) => {
                            key_character_bytes_observed(character, value, |units| {
                                work.advance(units)
                            })?
                        }
                        None => value,
                    };
                    state.keys.insert(value, work)?;
                }
                BoundKeys::Written(bound) => {
                    state.keys.admit(bound, row, work)?;
                }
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
            self.key.wire.merge(&mut state.keys, bytes, work)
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
            let mut builder = BinaryResultBuilder::new();
            let mut emitted = 0;
            for state in states {
                if emitted == expected {
                    return Err(internal(
                        "COUNT DISTINCT state iterator exceeded its extent",
                    ));
                }
                if state.failed {
                    return Err(KernelFailure::InstanceFailed);
                }
                let encoded = self.key.wire.encode(&state.keys, work)?;
                work.flush()?;
                builder.append_value(&encoded)?;
                work.flush()?;
                emitted += 1;
                work.step()?;
            }
            if emitted != expected {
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
            let mut emitted = 0;
            for state in states {
                if emitted == expected {
                    return Err(internal(
                        "COUNT DISTINCT state iterator exceeded its extent",
                    ));
                }
                if state.failed {
                    return Err(KernelFailure::InstanceFailed);
                }
                work.step()?;
                builder.append_value(count(&state.keys)?);
                emitted += 1;
            }
            if emitted != expected {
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

/// A JSON document is a key only as the whole argument. Inside a container it
/// keeps the refusal shared by the other DISTINCT aggregates.
pub(super) fn supports_source<E>(
    source: &ValueTypeRef,
    observe: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    if source.domain() == Some(ValueLogicalType::Json) {
        return Ok(true);
    }
    Ok(KeyRelation::Identical
        .validate_with_variant_leaves_observed(source, true, observe)?
        .is_ok())
}

pub(super) fn validate_contract(
    contract: &AggregateCallContract,
    meaning: Option<AggregateSemantics>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<CountKey, KernelFailure> {
    let selected = contract.call().selected();
    let [FunctionArgumentType::Value(source)] = selected.argument_types.as_ref() else {
        return Err(invalid("COUNT DISTINCT requires one value argument"));
    };
    let wire = match (meaning, contract.state_format().as_str()) {
        (Some(AggregateSemantics::DistinctCount), PLAIN_STATE_FORMAT) => CountWire::Plain,
        (Some(AggregateSemantics::VariantDistinctCount), VARIANT_STATE_FORMAT) => {
            CountWire::Variant
        }
        _ => {
            return Err(invalid(
                "COUNT DISTINCT has a foreign overload or state format",
            ));
        }
    };
    if !supports_source(source.value_type(), |_| work.step()).map_err(compile_failure)? {
        return Err(invalid(
            "COUNT DISTINCT has no installed key for this source",
        ));
    }
    let has_variant = contains_variant(source.value_type(), work).map_err(compile_failure)?;
    if has_variant != (wire == CountWire::Variant) {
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
    let bytes = |character| {
        ByteLayout::from_data_type(source.data_type())
            .map_or(KeyRead::Written, |layout| KeyRead::Bytes(layout, character))
    };
    let read = match key_leaf_with_json(source.value_type()) {
        Ok(Some(KeyLeaf::Signed | KeyLeaf::Decimal128 | KeyLeaf::Decimal256)) => {
            KeyRead::FixedWidth
        }
        Ok(Some(KeyLeaf::Bytes)) => bytes(None),
        Ok(Some(KeyLeaf::Character(character))) => bytes(Some(character)),
        _ => KeyRead::Written,
    };
    Ok(CountKey {
        operations: prepare(source, work)?,
        read,
        wire,
    })
}

#[cfg(test)]
#[path = "aggregate_count_distinct_failure_tests.rs"]
mod failure_tests;
