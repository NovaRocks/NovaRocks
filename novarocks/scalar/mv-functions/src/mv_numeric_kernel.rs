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

//! Selected kernels for the hidden reversible-state routes.

use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, Int64Array, StructArray,
    builder::{FixedSizeBinaryBuilder, Int64Builder},
};
use arrow_schema::DataType;
use novarocks_functions::PersistedSumDelta;
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::*;
use std::{alloc::Layout, sync::Arc};

#[derive(Debug)]
pub(crate) struct MvNumericBuildKernel {
    pub(super) contract: Arc<AggregateCallContract>,
    pub(super) maintenance: AggregateMaintenanceContract,
    pub(super) signed: bool,
}

pub(crate) struct BuildState {
    delta: AggregateNumericDelta,
    rows: i64,
}

impl PreparedAggregateKernel for MvNumericBuildKernel {
    type State = BuildState;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::FixedZero
    }
    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(1)?;
        Ok(BuildState {
            delta: self.maintenance.numeric_delta()?,
            rows: 0,
        })
    }
    fn retained_bytes(&self, _state: &Self::State) -> usize {
        // The inline delta owns one reference to the immutable prepared
        // contract shared with every group. It retains no additional heap.
        0
    }

    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
            || input.logical_arguments().len() != self.contract.call().logical_argument_count()
            || !input.order_arguments().is_empty()
        {
            return Err(invalid(
                "MV state update has a different exact argument layout",
            ));
        }
        Ok(input)
    }
    fn update_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'a>,
        selected_ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let row = input
            .selection()
            .row(selected_ordinal)
            .ok_or_else(|| invalid("MV state update row is not selected"))?;
        let value = input
            .logical_arguments()
            .first()
            .map(|argument| {
                AggregateMaintenanceValue::try_new(
                    argument.array(),
                    argument.value_row(selected_ordinal, row),
                )
            })
            .transpose()?;
        if self.signed {
            let weight = input
                .logical_arguments()
                .get(1)
                .ok_or_else(|| invalid("signed MV contribution is missing its weight"))?;
            let weight = count_at(weight.array(), weight.value_row(selected_ordinal, row))?;
            state
                .delta
                .add(value, weight, control)
                .map_err(maintenance_failure)?;
        } else {
            let rows = add_rows(state.rows, 1)?;
            state
                .delta
                .add(value, 1, control)
                .map_err(maintenance_failure)?;
            state.rows = rows;
        }
        Ok(())
    }
    fn prepare_merge<'a>(
        &'a self,
        input: SelectedAggregateMergeInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid("MV state merge has a different exact state layout"));
        }
        Ok(input)
    }
    fn merge_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'a>,
        selected_ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let row = input
            .selection()
            .row(selected_ordinal)
            .ok_or_else(|| invalid("MV state merge row is not selected"))?;
        let argument = input.state();
        let address = argument.value_row(selected_ordinal, row);
        let array = argument
            .array()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("MV state merge requires its exact ROW carrier"))?;
        if address >= array.len() || array.is_null(address) {
            return Err(invalid("MV state merge requires an actual state row"));
        }
        if self.signed {
            if array.num_columns() != 3 {
                return Err(invalid(
                    "signed MV SUM must merge its three exact components",
                ));
            }
            let parts = sum_delta_at(
                &self.maintenance,
                (array.column(0), address),
                count_at(array.column(1), address)?,
                count_at(array.column(2), address)?,
            )?;
            return state
                .delta
                .merge_sum_delta(parts)
                .map_err(maintenance_failure);
        }
        let rows_column = array
            .columns()
            .last()
            .ok_or_else(|| invalid("MV state merge row has no cardinality lane"))?;
        let incoming_rows = count_at(rows_column, address)?;
        let incoming = decode_numeric(
            &self.maintenance,
            &array.columns()[..array.num_columns() - 1],
            address,
        )?;
        let rows = add_rows(state.rows, incoming_rows)?;
        state
            .delta
            .merge_positive_state(incoming, incoming_rows)
            .map_err(maintenance_failure)?;
        state.rows = rows;
        Ok(())
    }
    fn build_intermediate<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        self.emit(
            states,
            self.contract.intermediate_type().data_type(),
            true,
            control,
        )
    }
    fn build_final<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        self.emit(
            states,
            self.contract.final_type().data_type(),
            false,
            control,
        )
    }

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
                1,
            )
            .map_err(novarocks_functions::kernel_control::compile_failure)?;
        Ok(Arc::new(Self {
            contract,
            maintenance: self.maintenance.clone(),
            signed: self.signed,
        }))
    }
}

impl MvNumericBuildKernel {
    fn emit<'s, I>(
        &self,
        states: I,
        data: &DataType,
        include_rows: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s BuildState>,
    {
        observed(control, |work| {
            let DataType::Struct(fields) = data else {
                return Err(internal("MV state output declaration must be a ROW"));
            };
            let count = states.len();
            let shape = self.maintenance.numeric_empty_state()?;
            let expected_width = match shape {
                AggregateNumericState::Count(_) | AggregateNumericState::Boolean { .. } => None,
                AggregateNumericState::SumI128 { .. } => Some(16),
                AggregateNumericState::SumI256 { .. } => Some(32),
            };
            Layout::array::<i64>(count).map_err(|_| KernelFailure::ResourceExhausted)?;
            let mut sum = if let Some(width) = expected_width {
                Layout::from_size_align(
                    count
                        .checked_mul(width as usize)
                        .ok_or(KernelFailure::ResourceExhausted)?,
                    1,
                )
                .map_err(|_| KernelFailure::ResourceExhausted)?;
                work.flush()?;
                Some(FixedSizeBinaryBuilder::with_capacity(count, width))
            } else {
                None
            };
            let mut counts = Int64Builder::with_capacity(count);
            let mut false_counts = matches!(shape, AggregateNumericState::Boolean { .. })
                .then(|| Int64Builder::with_capacity(count));
            let mut rows =
                (include_rows || self.signed).then(|| Int64Builder::with_capacity(count));
            for state in states {
                work.step()?;
                if self.signed {
                    let builder = sum.as_mut().expect("signed MV SUM has a sum lane");
                    let (added, removed) = match state.delta.sum_delta_components()? {
                        PersistedSumDelta::Narrow(value, added, removed) => {
                            builder.append_value(value.encode()).map_err(arrow_extent)?;
                            (added, removed)
                        }
                        PersistedSumDelta::Wide(value, added, removed) => {
                            builder.append_value(value.encode()).map_err(arrow_extent)?;
                            (added, removed)
                        }
                    };
                    counts.append_value(added);
                    rows.as_mut()
                        .expect("signed MV SUM has a retraction lane")
                        .append_value(removed);
                    continue;
                }
                let state_value = state
                    .delta
                    .clone()
                    .apply(shape, 0, state.rows)
                    .map_err(maintenance_failure)?;
                if !include_rows {
                    self.maintenance
                        .require_complete_numeric_reproducibility(state_value)?;
                }
                match (state_value, &mut sum) {
                    (AggregateNumericState::Count(count), None) => counts.append_value(count),
                    (
                        AggregateNumericState::Boolean {
                            true_count,
                            false_count,
                        },
                        None,
                    ) => {
                        counts.append_value(true_count);
                        false_counts
                            .as_mut()
                            .ok_or_else(|| internal("MV Boolean state has no false count lane"))?
                            .append_value(false_count);
                    }
                    (AggregateNumericState::SumI128 { sum, non_nulls }, Some(builder)) => {
                        builder.append_value(sum.encode()).map_err(arrow_extent)?;
                        counts.append_value(non_nulls);
                    }
                    (AggregateNumericState::SumI256 { sum, non_nulls }, Some(builder)) => {
                        builder.append_value(sum.encode()).map_err(arrow_extent)?;
                        counts.append_value(non_nulls);
                    }
                    _ => return Err(internal("MV numeric accumulator changed its durable type")),
                }
                if let Some(rows) = &mut rows {
                    rows.append_value(state.rows);
                }
            }
            work.flush()?;
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
            if let Some(mut sum) = sum {
                columns.push(Arc::new(sum.finish()));
            }
            columns.push(Arc::new(counts.finish()));
            if let Some(mut false_counts) = false_counts {
                columns.push(Arc::new(false_counts.finish()));
            }
            if let Some(mut rows) = rows {
                columns.push(Arc::new(rows.finish()));
            }
            if columns.first().is_none_or(|column| column.len() != count) {
                return Err(internal(
                    "MV numeric state output has a different group count",
                ));
            }
            let result =
                StructArray::try_new(fields.clone(), columns, None).map_err(arrow_extent)?;
            work.flush()?;
            Ok(Arc::new(result) as ArrayRef)
        })
    }
}

fn decode_numeric(
    contract: &AggregateMaintenanceContract,
    columns: &[ArrayRef],
    row: usize,
) -> Result<AggregateNumericState, KernelFailure> {
    if columns.len() != contract.components().len()
        || columns
            .iter()
            .zip(contract.components())
            .any(|(column, component)| column.data_type() != component.value_type.data_type())
    {
        return Err(invalid(
            "MV state row has a different durable component layout",
        ));
    }
    match contract.numeric_empty_state()? {
        AggregateNumericState::Count(_) => {
            Ok(AggregateNumericState::Count(count_at(&columns[0], row)?))
        }
        AggregateNumericState::SumI128 { .. } => Ok(AggregateNumericState::SumI128 {
            sum: ExactSumI128V1::decode(fixed_at(&columns[0], row)?),
            non_nulls: count_at(&columns[1], row)?,
        }),
        AggregateNumericState::SumI256 { .. } => Ok(AggregateNumericState::SumI256 {
            sum: ExactSumI256V1::decode(fixed_at(&columns[0], row)?),
            non_nulls: count_at(&columns[1], row)?,
        }),
        AggregateNumericState::Boolean { .. } => Ok(AggregateNumericState::Boolean {
            true_count: count_at(&columns[0], row)?,
            false_count: count_at(&columns[1], row)?,
        }),
    }
}

fn sum_delta_at(
    contract: &AggregateMaintenanceContract,
    sum: (&ArrayRef, usize),
    inserted: i64,
    retracted: i64,
) -> Result<PersistedSumDelta, KernelFailure> {
    let (array, row) = sum;
    match contract.numeric_empty_state()? {
        AggregateNumericState::SumI128 { .. } => Ok(PersistedSumDelta::Narrow(
            ExactSumI128V1::decode(fixed_at(array, row)?),
            inserted,
            retracted,
        )),
        AggregateNumericState::SumI256 { .. } => Ok(PersistedSumDelta::Wide(
            ExactSumI256V1::decode(fixed_at(array, row)?),
            inserted,
            retracted,
        )),
        _ => Err(invalid("selected MV delta is not SUM")),
    }
}

fn count_at(array: &ArrayRef, row: usize) -> Result<i64, KernelFailure> {
    let array = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|array| row < array.len() && !array.is_null(row))
        .ok_or_else(|| invalid("MV state requires a non-NULL BIGINT count lane"))?;
    Ok(array.value(row))
}

fn fixed_at<const N: usize>(array: &ArrayRef, row: usize) -> Result<[u8; N], KernelFailure> {
    let array = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .filter(|array| row < array.len() && !array.is_null(row))
        .ok_or_else(|| invalid("MV state requires a non-NULL fixed-width sum lane"))?;
    array
        .value(row)
        .try_into()
        .map_err(|_| invalid("MV state sum lane has a different exact width"))
}

fn add_rows(current: i64, incoming: i64) -> Result<i64, KernelFailure> {
    if incoming < 0 {
        return Err(invalid("MV state exchange group count is negative"));
    }
    current
        .checked_add(incoming)
        .ok_or_else(|| internal("MV state group count overflows BIGINT"))
}

fn arrow_extent(_source: arrow_schema::ArrowError) -> KernelFailure {
    internal("MV numeric kernel output differs from its exact array layout")
}

fn maintenance_failure(error: AggregateMaintenanceError) -> KernelFailure {
    match error {
        AggregateMaintenanceError::Kernel(source) => source,
        AggregateMaintenanceError::Inconsistent(source) => KernelFailure::from_domain(source),
    }
}

fn observed<T>(
    control: &dyn KernelEvaluationControl,
    body: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = body(&mut work);
    work.finish_result(result)
}
