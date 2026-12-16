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

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float64Array, Int64Array, StructArray,
    builder::{BooleanBuilder, Int64Builder},
};
use novarocks_functions::{aggregate_scalar::BinaryResultBuilder, authoring::BatchAlgorithm, *};

use std::{alloc::Layout, sync::Arc};

pub(super) struct Transition {
    pub(super) program: AggregateSketchProgram,
    pub(super) signed: bool,
    pub(super) accuracy: Option<u64>,
}

pub(super) struct RequireBinary {
    pub(super) program: AggregateSketchProgram,
    pub(super) accuracy: Option<u64>,
}

pub(super) struct Finish {
    pub(super) program: AggregateSketchProgram,
    pub(super) accuracy: Option<u64>,
}
fn maintenance_failure(error: AggregateMaintenanceError) -> KernelFailure {
    match error {
        AggregateMaintenanceError::Kernel(source) => source,
        AggregateMaintenanceError::Inconsistent(source) => KernelFailure::from_domain(source),
    }
}

fn input_payload(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<&[u8], KernelFailure> {
    let index = argument.value_row(ordinal, row);
    payload_at(argument.array(), index)
}

fn payload_at(array: &ArrayRef, index: usize) -> Result<&[u8], KernelFailure> {
    optional_payload_at(array, index)?
        .ok_or_else(|| KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch))
}

fn optional_payload_at(array: &ArrayRef, index: usize) -> Result<Option<&[u8]>, KernelFailure> {
    let array = array
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .filter(|array| index < array.len())
        .ok_or_else(|| {
            KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch)
        })?;
    Ok((!array.is_null(index)).then(|| array.value(index)))
}

fn finish_payloads(output: &mut BinaryResultBuilder) -> Result<ArrayRef, KernelFailure> {
    // The ordinary encoder appends into checked 32-bit Binary offsets.
    // Arrow reuses those payload bytes as the backing buffer for long views.
    let encoded = output.finish()?;
    Ok(Arc::new(BinaryViewArray::from(&encoded)))
}

fn verify_accuracy(
    arguments: &[EvaluatedArgument<'_>],
    argument: usize,
    expected: Option<u64>,
    ordinal: usize,
    row: usize,
) -> Result<(), KernelFailure> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let actual = arguments.get(argument).and_then(|argument| {
        let index = argument.value_row(ordinal, row);
        argument
            .array()
            .as_any()
            .downcast_ref::<Float64Array>()
            .filter(|array| index < array.len() && !array.is_null(index))
            .map(|array| array.value(index).to_bits())
    });
    if actual != Some(expected) {
        return Err(invalid(
            "MV sketch accuracy differs from its selected fixed constant",
        ));
    }
    Ok(())
}

fn signed_payload(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<(&[u8], bool), KernelFailure> {
    let index = argument.value_row(ordinal, row);
    let bad = || KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch);
    let lanes = argument
        .array()
        .as_any()
        .downcast_ref::<StructArray>()
        .filter(|array| index < array.len() && !array.is_null(index) && array.num_columns() == 2)
        .ok_or_else(bad)?;
    let positive = payload_at(lanes.column(0), index)?;
    let repair = lanes
        .column(1)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .filter(|array| index < array.len() && !array.is_null(index))
        .map(|array| array.value(index))
        .ok_or_else(bad)?;
    Ok((positive, repair))
}

impl BatchAlgorithm for Transition {
    type State = Arc<dyn AggregateStateAllocator>;
    const BROADCAST: bool = true;
    const REQUIRES_ALLOCATION_HOST: bool = true;
    fn initialize(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self::State, KernelFailure> {
        allocator.ok_or_else(|| invalid("MV sketch transition requires its scalar allocation host"))
    }
    fn evaluate<'a>(
        &self,
        host: &mut Self::State,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let arguments = input.arguments();
        let state_arguments = if self.accuracy.is_some() {
            let (_, state_arguments) = arguments
                .split_last()
                .ok_or_else(|| invalid("MV sketch transition lacks its selected accuracy"))?;
            state_arguments
        } else {
            arguments
        };
        let accuracy_index = if self.signed { 6 } else { 5 };
        let (old, delta, old_rows, retracted_rows, new_rows) = match (state_arguments, self.signed)
        {
            ([old, delta, old_rows, retracted_rows, _witness], false) => {
                (*old, *delta, *old_rows, *retracted_rows, None)
            }
            ([old, delta, old_rows, retracted_rows, new_rows, _witness], true) => {
                (*old, *delta, *old_rows, *retracted_rows, Some(*new_rows))
            }
            _ => return Err(invalid("MV sketch transition lacks its selected lanes")),
        };
        let bad = || KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch);
        let rows = input.selection();
        let mut output = BinaryResultBuilder::new();
        let mut repairs = self
            .signed
            .then(|| BooleanBuilder::with_capacity(rows.len()));
        control.checkpoint(0)?;
        for (ordinal, row) in rows.iter().enumerate() {
            control.checkpoint(1)?;
            verify_accuracy(arguments, accuracy_index, self.accuracy, ordinal, row)?;
            let (positive, repair) = signed_payload(delta, ordinal, row)?;
            let retracted = optional_count(retracted_rows, ordinal, row)?.ok_or_else(bad)?;
            if !self.signed && (retracted != 0 || repair) {
                return Err(KernelFailure::from_domain(
                    AggregateStateInconsistency::UnexpectedSketchRetraction,
                ));
            }
            let old_payload = optional_payload(old, ordinal, row)?;
            let prior_rows = optional_count(old_rows, ordinal, row)?;
            match (prior_rows, old_payload) {
                (None, None) => {}
                (Some(i), Some(_)) if i > 0 => {}
                _ => return Err(bad()),
            }
            let prior = prior_rows.unwrap_or(0);
            if !(0..=prior).contains(&retracted) {
                return Err(KernelFailure::from_domain(
                    AggregateStateInconsistency::ExcessRetraction {
                        required: retracted,
                        available: prior,
                    },
                ));
            }
            if repair && retracted == 0 {
                return Err(bad());
            }
            let next = new_rows
                .map(|arg| optional_count(arg, ordinal, row))
                .transpose()?
                .flatten();
            if self.signed && next.is_none_or(|count| count < prior - retracted) {
                return Err(bad());
            }
            let mut state = self
                .program
                .create_state(Arc::clone(host), old_payload, control)
                .map_err(maintenance_failure)?;
            state
                .merge_insertions(positive, control)
                .map_err(maintenance_failure)?;
            if repair {
                // Both input formats are verified. The empty sketch is a
                // typed placeholder until the exact repaired group is chosen.
                drop(state);
                state = self
                    .program
                    .create_state(Arc::clone(host), None, control)
                    .map_err(maintenance_failure)?;
            }
            if next == Some(0) && !repair {
                // A disappearing group with only NULL retractions must
                // already have held the ordinary empty sketch.
                let AggregateMaintenanceUpdate::Ready(empty) =
                    state.finish(control).map_err(maintenance_failure)?
                else {
                    return Err(bad());
                };
                if empty.estimate != 0 {
                    return Err(bad());
                }
                output.append_value(empty.encoded.value(0))?;
            } else {
                state
                    .append_encoded(&mut output, control)
                    .map_err(maintenance_failure)?;
            }
            if let Some(repairs) = repairs.as_mut() {
                repairs.append_value(repair);
            }
        }
        control.checkpoint(0)?;
        let payload = finish_payloads(&mut output)?;
        let result = match (repairs, input.contract().result_type().data_type()) {
            (Some(mut repairs), arrow_schema::DataType::Struct(fields)) => {
                let row = StructArray::try_new(
                    fields.clone(),
                    vec![payload, Arc::new(repairs.finish())],
                    None,
                )
                .map_err(|_| internal("MV sketch transition returned a foreign ROW layout"))?;
                Arc::new(row) as ArrayRef
            }
            (None, arrow_schema::DataType::BinaryView) => payload,
            _ => return Err(internal("MV sketch transition lost its selected result")),
        };
        SelectedValues::try_new(
            rows,
            input.contract().result_type().data_type(),
            result,
            Box::default(),
        )
        .map_err(|_| internal("MV sketch transition returned a different selected layout"))
    }
}
fn optional_count(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<Option<i64>, KernelFailure> {
    let index = argument.value_row(ordinal, row);
    let array = argument
        .array()
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|array| index < array.len())
        .ok_or_else(|| {
            KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch)
        })?;
    Ok((!array.is_null(index)).then(|| array.value(index)))
}

fn optional_payload(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<Option<&[u8]>, KernelFailure> {
    optional_payload_at(argument.array(), argument.value_row(ordinal, row))
}

impl BatchAlgorithm for RequireBinary {
    type State = ();
    const BROADCAST: bool = true;
    const REQUIRES_ALLOCATION_HOST: bool = true;
    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let chosen = match (input.arguments(), self.accuracy) {
            ([chosen, _], None) | ([chosen, _, _], Some(_)) => *chosen,
            _ => {
                return Err(invalid(
                    "MV sketch repair output lacks its selected payload",
                ));
            }
        };
        let rows = input.selection();
        let mut output = BinaryResultBuilder::new();
        control.checkpoint(0)?;
        for (ordinal, row) in rows.iter().enumerate() {
            verify_accuracy(input.arguments(), 2, self.accuracy, ordinal, row)?;
            let payload = input_payload(chosen, ordinal, row)?;
            self.program
                .estimate_encoded(payload, control)
                .map_err(maintenance_failure)?;
            output.append_value(payload)?;
        }
        control.checkpoint(0)?;
        SelectedValues::try_new(
            rows,
            input.contract().result_type().data_type(),
            finish_payloads(&mut output)?,
            Box::default(),
        )
        .map_err(|_| internal("MV sketch repair output changed its selected layout"))
    }
}
impl BatchAlgorithm for Finish {
    type State = ();
    const BROADCAST: bool = true;
    const REQUIRES_ALLOCATION_HOST: bool = true;
    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let [payload, ..] = input.arguments() else {
            return Err(invalid("MV sketch finalizer lacks its selected payload"));
        };
        let rows = input.selection();
        Layout::array::<i64>(rows.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
        control.checkpoint(0)?;
        let mut values = Int64Builder::with_capacity(rows.len());
        for (ordinal, row) in rows.iter().enumerate() {
            verify_accuracy(input.arguments(), 2, self.accuracy, ordinal, row)?;
            let encoded = input_payload(*payload, ordinal, row)?;
            values.append_value(
                self.program
                    .estimate_encoded(encoded, control)
                    .map_err(maintenance_failure)?,
            );
        }
        control.checkpoint(0)?;
        SelectedValues::try_new(
            rows,
            input.contract().result_type().data_type(),
            Arc::new(values.finish()),
            Box::default(),
        )
        .map_err(|_| internal("MV sketch finalizer returned a different selected layout"))
    }
}
