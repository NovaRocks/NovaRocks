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
use crate::kernel_control::{compile_failure, internal, invalid};
use crate::*;
use arrow_array::{
    Array, ArrayRef, Int64Array, StructArray,
    builder::{BooleanBuilder, Int8Builder, Int16Builder, Int32Builder, Int64Builder},
};
use arrow_schema::DataType;
use novarocks_type_contract::{CompilePhase, PureCompileControl};
use std::{alloc::Layout, sync::Arc};

use super::{ExtremaState, MvExtremumBuildKernel, Witness, fixed, observed};
use crate::builtin::aggregate_extrema::ExtremaValue;

fn inconsistent() -> KernelFailure {
    KernelFailure::from_domain(AggregateStateInconsistency::InvalidExtremaWitness)
}

fn maintenance_failure(source: AggregateMaintenanceError) -> KernelFailure {
    match source {
        AggregateMaintenanceError::Kernel(source) => source,
        AggregateMaintenanceError::Inconsistent(source) => KernelFailure::from_domain(source),
    }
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

#[derive(Clone, Debug)]
pub(crate) struct SignedExtremumApplyKernel {
    pub(crate) contract: Arc<ScalarCallContract>,
    pub(crate) domain: AggregateMaintenanceContract,
    pub(crate) append_only: bool,
}

impl PreparedScalarKernel for SignedExtremumApplyKernel {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }
    fn supports_scalar_broadcast(&self, _: usize) -> bool {
        true
    }

    fn invocation_resource_profile(&self) -> Option<ScalarInvocationResourceProfile> {
        use crate::scalar_resources::PrimitiveBuilderOutput::*;
        let value = match self.domain.result().data_type() {
            DataType::Int8 => Int8,
            DataType::Int16 => Int16,
            DataType::Int32 => Int32,
            DataType::Int64 => Int64,
            _ => unreachable!("signed extremum selects only exact integral carriers"),
        };
        Some(ScalarInvocationResourceProfile::mv_extremum_transition(
            value,
            !self.append_only,
        ))
    }

    fn instance_retained_upper_bound(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn instance_inline_allocation_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(self.clone()))
    }
}

fn witness_value(
    array: &ArrayRef,
    row: usize,
) -> Result<Option<AggregateMaintenanceValue<'_>>, KernelFailure> {
    let value = AggregateMaintenanceValue::try_new(array, row)?;
    Ok((!array.is_null(row)).then_some(value))
}

impl SignedExtremumApplyKernel {
    fn apply<'a>(
        &self,
        arguments: &[EvaluatedArgument<'a>],
        ordinal: usize,
        row: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<AggregateMaintenanceUpdate<AggregateExtremumState<'a>>, KernelFailure> {
        let [
            old_value,
            old_count,
            old_total,
            old_rows,
            receipt,
            new_rows,
            group_retractions @ ..,
        ] = arguments
        else {
            return Err(invalid(
                "signed extremum apply received a foreign argument layout",
            ));
        };
        let address = |argument: &EvaluatedArgument<'a>| argument.value_row(ordinal, row);
        let old = witness_value(old_value.array(), address(old_value))?;
        let count = int_column(old_count.array(), address(old_count))?;
        let total = int_column(old_total.array(), address(old_total))?;
        let old_rows = int_column(old_rows.array(), address(old_rows))?;
        let new_rows = required_int(new_rows.array(), address(new_rows))?;
        let (old, old_rows) = match (old_rows, count, total) {
            (None, None, None) if old.is_none() => (AggregateExtremumState::empty(), 0),
            (Some(rows), Some(multiplicity), Some(non_nulls)) => (
                AggregateExtremumState {
                    value: old,
                    multiplicity,
                    non_nulls,
                },
                rows,
            ),
            _ => return Err(inconsistent()),
        };

        let index = address(receipt);
        let lanes = required_row(receipt.array(), index, 6)?;
        if self.append_only {
            let [group_retractions] = group_retractions else {
                return Err(invalid(
                    "append-only extremum lacks its checked group retraction lane",
                ));
            };
            let rows = required_int(group_retractions.array(), address(group_retractions))?;
            let non_nulls = required_int(lanes.column(1), index)?;
            if rows != 0 || non_nulls != 0 {
                return Err(KernelFailure::from_domain(
                    AggregateStateInconsistency::UnexpectedExtremumRetraction { rows, non_nulls },
                ));
            }
        } else if !group_retractions.is_empty() {
            return Err(invalid(
                "signed extremum has a foreign group retraction witness",
            ));
        }
        let edge = |total, representative, count| -> Result<_, KernelFailure> {
            Ok(AggregateExtremumState {
                value: witness_value(lanes.column(representative), index)?,
                multiplicity: required_int(lanes.column(count), index)?,
                non_nulls: required_int(lanes.column(total), index)?,
            })
        };
        self.domain
            .extremum_delta_from_integral_summary(edge(0, 2, 3)?, edge(1, 4, 5)?, control)
            .and_then(|delta| delta.apply(old, old_rows, new_rows, control))
            .map_err(maintenance_failure)
    }
}

impl ScalarKernelInstance for SignedExtremumApplyKernel {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if !std::ptr::eq(input.contract(), self.contract.as_ref()) {
            return Err(invalid(
                "signed extremum apply uses a foreign selected contract",
            ));
        }
        observed(control, |work| {
            let selection = input.selection();
            let rows = selection.len();
            let DataType::Struct(fields) = self.contract.result_type().data_type() else {
                return Err(internal("signed extremum apply has a foreign result row"));
            };
            work.flush()?;
            let mut value = IntegralOutput::new(self.domain.result().data_type(), rows)?;
            let mut needs_repair = (!self.append_only).then(|| BooleanBuilder::with_capacity(rows));
            let mut multiplicity = Int64Builder::with_capacity(rows);
            let mut non_nulls = Int64Builder::with_capacity(rows);
            for (ordinal, row) in selection.iter().enumerate() {
                work.step()?;
                work.flush()?;
                match self.apply(input.arguments(), ordinal, row, control)? {
                    AggregateMaintenanceUpdate::Ready(state) => {
                        let representative = state
                            .value
                            .map(|value| {
                                fixed::read(
                                    value.array().as_ref(),
                                    value.row(),
                                    self.domain.result(),
                                    work,
                                )
                            })
                            .transpose()?
                            .flatten();
                        value.append(representative)?;
                        if let Some(needs_repair) = &mut needs_repair {
                            needs_repair.append_value(false);
                        }
                        multiplicity.append_value(state.multiplicity);
                        non_nulls.append_value(state.non_nulls);
                    }
                    AggregateMaintenanceUpdate::NeedsRecompute => {
                        let Some(needs_repair) = &mut needs_repair else {
                            return Err(KernelFailure::from_domain(
                                AggregateStateInconsistency::UnexpectedExtremumRepair,
                            ));
                        };
                        needs_repair.append_value(true);
                        value.append(None)?;
                        multiplicity.append_value(0);
                        non_nulls.append_value(0);
                    }
                }
            }
            work.flush()?;
            let mut lanes: Vec<ArrayRef> = Vec::with_capacity(fields.len());
            if let Some(mut needs_repair) = needs_repair {
                lanes.push(Arc::new(needs_repair.finish()));
            }
            lanes.extend([
                value.finish(),
                Arc::new(multiplicity.finish()),
                Arc::new(non_nulls.finish()),
            ]);
            let output = StructArray::try_new(fields.clone(), lanes, None)
                .map_err(|_| internal("signed extremum apply emitted a foreign result row"))?;
            SelectedValues::try_new(
                selection,
                self.contract.result_type().data_type(),
                Arc::new(output),
                Box::default(),
            )
            .map_err(|_| internal("signed extremum apply emitted a foreign selection"))
        })
    }
}
