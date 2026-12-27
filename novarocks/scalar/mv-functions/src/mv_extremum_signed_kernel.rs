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

//! Signed integral witness reductions and checked original-call transitions.
use arrow_array::{
    Array, ArrayRef, Int64Array, StructArray,
    builder::{Int8Builder, Int16Builder, Int32Builder, Int64Builder},
};
use arrow_schema::DataType;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::{alloc::Layout, sync::Arc};

use super::{ExtremaState, MvExtremumBuildKernel, Witness, observed};
use novarocks_functions::aggregate_values::aggregate_extrema::ExtremaValue;

fn inconsistent() -> KernelFailure {
    KernelFailure::from_domain(AggregateStateInconsistency::InvalidExtremaWitness)
}

fn int_column(array: &ArrayRef, row: usize) -> Result<Option<i64>, KernelFailure> {
    let values = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|values| row < values.len())
        .ok_or_else(inconsistent)?;
    Ok((!values.is_null(row)).then(|| values.value(row)))
}

fn required_int(array: &ArrayRef, row: usize) -> Result<i64, KernelFailure> {
    int_column(array, row)?.ok_or_else(inconsistent)
}

fn required_row(array: &ArrayRef, row: usize, width: usize) -> Result<&StructArray, KernelFailure> {
    array
        .as_any()
        .downcast_ref::<StructArray>()
        .filter(|values| {
            row < values.len() && !values.is_null(row) && values.num_columns() == width
        })
        .ok_or_else(inconsistent)
}

enum IntegralOutput {
    Tiny(Int8Builder),
    Small(Int16Builder),
    Integer(Int32Builder),
    Big(Int64Builder),
}

impl IntegralOutput {
    fn new(data_type: &DataType, rows: usize) -> Result<Self, KernelFailure> {
        Layout::array::<i64>(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
        Ok(match data_type {
            DataType::Int8 => Self::Tiny(Int8Builder::with_capacity(rows)),
            DataType::Int16 => Self::Small(Int16Builder::with_capacity(rows)),
            DataType::Int32 => Self::Integer(Int32Builder::with_capacity(rows)),
            DataType::Int64 => Self::Big(Int64Builder::with_capacity(rows)),
            _ => return Err(internal("signed extremum has a non-integral output")),
        })
    }

    fn append(&mut self, value: Option<ExtremaValue>) -> Result<(), KernelFailure> {
        let value = match value {
            None => None,
            Some(ExtremaValue::I64(value)) => Some(value),
            Some(_) => return Err(internal("signed extremum has a foreign representative")),
        };
        let width_error = |_| internal("signed extremum representative exceeds its original width");
        match self {
            Self::Tiny(output) => {
                output.append_option(value.map(i8::try_from).transpose().map_err(width_error)?)
            }
            Self::Small(output) => {
                output.append_option(value.map(i16::try_from).transpose().map_err(width_error)?)
            }
            Self::Integer(output) => {
                output.append_option(value.map(i32::try_from).transpose().map_err(width_error)?)
            }
            Self::Big(output) => output.append_option(value),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Tiny(mut builder) => Arc::new(builder.finish()),
            Self::Small(mut builder) => Arc::new(builder.finish()),
            Self::Integer(mut builder) => Arc::new(builder.finish()),
            Self::Big(mut builder) => Arc::new(builder.finish()),
        }
    }
}

#[derive(Debug)]
pub(crate) struct SignedExtremumDeltaKernel {
    pub(crate) witness: MvExtremumBuildKernel,
}

pub(crate) struct SignedExtremumState {
    positive: ExtremaState,
    negative: ExtremaState,
}

impl SignedExtremumDeltaKernel {
    fn emit<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state SignedExtremumState>,
    {
        observed(control, |work| {
            let DataType::Struct(fields) = self.contract().final_type().data_type() else {
                return Err(internal(
                    "signed extremum receipt lost its exact row layout",
                ));
            };
            let rows = states.len();
            let ty = self.witness.domain.result().data_type();
            work.flush()?;
            let mut positive = IntegralOutput::new(ty, rows)?;
            let mut negative = IntegralOutput::new(ty, rows)?;
            work.flush()?;
            let mut inserted = Int64Builder::with_capacity(rows);
            let mut retracted = Int64Builder::with_capacity(rows);
            let mut positive_count = Int64Builder::with_capacity(rows);
            let mut negative_count = Int64Builder::with_capacity(rows);
            for state in states {
                work.step()?;
                let (Witness::Fixed(plus), Witness::Fixed(minus)) =
                    (&state.positive.winner, &state.negative.winner)
                else {
                    return Err(internal("signed extremum retained a nonintegral witness"));
                };
                positive.append(*plus)?;
                negative.append(*minus)?;
                inserted.append_value(state.positive.non_nulls);
                retracted.append_value(state.negative.non_nulls);
                positive_count.append_value(state.positive.multiplicity);
                negative_count.append_value(state.negative.multiplicity);
            }
            work.flush()?;
            let output = StructArray::try_new(
                fields.clone(),
                vec![
                    Arc::new(inserted.finish()),
                    Arc::new(retracted.finish()),
                    positive.finish(),
                    Arc::new(positive_count.finish()),
                    negative.finish(),
                    Arc::new(negative_count.finish()),
                ],
                None,
            )
            .map_err(|_| internal("signed extremum emitted a foreign row layout"))?;
            Ok(Arc::new(output) as ArrayRef)
        })
    }
}

impl PreparedAggregateKernel for SignedExtremumDeltaKernel {
    type State = SignedExtremumState;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        self.witness.contract()
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::FixedZero
    }
    fn retained_bytes(&self, _: &Self::State) -> usize {
        0
    }

    fn supports_local_stages(&self) -> bool {
        true
    }

    fn clone_for_local_phase(
        &self,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, KernelFailure> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 1)
            .map_err(compile_failure)?;
        Ok(Arc::new(Self {
            witness: MvExtremumBuildKernel {
                contract,
                operation: self.witness.operation,
                domain: self.witness.domain.clone(),
            },
        }))
    }

    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        let empty = || ExtremaState {
            winner: Witness::Fixed(None),
            multiplicity: 0,
            non_nulls: 0,
        };
        control.checkpoint(1)?;
        Ok(SignedExtremumState {
            positive: empty(),
            negative: empty(),
        })
    }

    fn prepare_update<'a>(
        &'a self,
        input: Self::PreparedUpdateBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.contract(), self.contract().as_ref())
            || !self.contract().phase().consumes_logical_arguments()
            || input.logical_arguments().len() != 2
            || !input.order_arguments().is_empty()
        {
            return Err(invalid(
                "signed extremum update differs from its selected call",
            ));
        }
        Ok(input)
    }

    fn update_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        observed(control, |work| {
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("signed extremum row not selected"))?;
            let [value, weight] = input.logical_arguments() else {
                return Err(invalid("signed extremum has foreign arguments"));
            };
            let weight = required_int(weight.array(), weight.value_row(ordinal, row))?;
            if weight == 0 {
                return Ok(());
            }
            let Some(candidate) = self.witness.read(
                value.array(),
                value.value_row(ordinal, row),
                self.witness.input_type(),
                work,
            )?
            else {
                return Ok(());
            };
            let bucket = if weight > 0 {
                &mut state.positive
            } else {
                &mut state.negative
            };
            let count = weight.checked_abs().ok_or_else(|| {
                KernelFailure::from_domain(AggregateStateInconsistency::DeltaCountOverflow)
            })?;
            self.witness
                .add_witness(bucket, Some(candidate), count, count, work)
        })
    }

    fn prepare_merge<'a>(
        &'a self,
        input: Self::PreparedMergeBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.contract(), self.contract().as_ref())
            || self.contract().phase().consumes_logical_arguments()
        {
            return Err(invalid(
                "signed extremum merge differs from its selected exchange",
            ));
        }
        Ok(input)
    }

    fn merge_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        observed(control, |work| {
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("signed extremum merge row not selected"))?;
            let value = input.state();
            let index = value.value_row(ordinal, row);
            let lanes = required_row(value.array(), index, 6)?;
            for (bucket, total, edge, count) in [
                (&mut state.positive, 0, 2, 3),
                (&mut state.negative, 1, 4, 5),
            ] {
                let candidate = self.witness.read(
                    lanes.column(edge),
                    index,
                    self.witness.domain.result(),
                    work,
                )?;
                let total = required_int(lanes.column(total), index)?;
                let count = required_int(lanes.column(count), index)?;
                self.witness
                    .add_witness(bucket, candidate, count, total, work)?;
            }
            Ok(())
        })
    }

    fn build_intermediate<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        self.emit(states, control)
    }

    fn build_final<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        self.emit(states, control)
    }
}
