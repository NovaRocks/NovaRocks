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
    Array, ArrayRef, Int64Array, StructArray,
    builder::{BooleanBuilder, Int8Builder, Int16Builder, Int32Builder, Int64Builder},
};
use novarocks_functions::{authoring::BatchAlgorithm, *};

use arrow_schema::DataType;
use std::{alloc::Layout, sync::Arc};

pub(super) struct Apply {
    pub(super) domain: AggregateMaintenanceContract,
    pub(super) append_only: bool,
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

    fn append(
        &mut self,
        value: Option<AggregateMaintenanceValue<'_>>,
    ) -> Result<(), KernelFailure> {
        // The ordinary implementation has already selected the exact source
        // witness. Copy its original signed value without a wider conversion.
        fn read<T: arrow_array::types::ArrowPrimitiveType>(
            value: AggregateMaintenanceValue<'_>,
        ) -> Result<T::Native, KernelFailure> {
            let column = value
                .array()
                .as_any()
                .downcast_ref::<arrow_array::PrimitiveArray<T>>()
                .ok_or_else(|| internal("signed extremum has a foreign representative"))?;
            Ok(column.value(value.row()))
        }
        use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
        match self {
            Self::Tiny(output) => output.append_option(value.map(read::<Int8Type>).transpose()?),
            Self::Small(output) => output.append_option(value.map(read::<Int16Type>).transpose()?),
            Self::Integer(output) => {
                output.append_option(value.map(read::<Int32Type>).transpose()?)
            }
            Self::Big(output) => output.append_option(value.map(read::<Int64Type>).transpose()?),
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

fn witness_value(
    array: &ArrayRef,
    row: usize,
) -> Result<Option<AggregateMaintenanceValue<'_>>, KernelFailure> {
    let value = AggregateMaintenanceValue::try_new(array, row)?;
    Ok((!array.is_null(row)).then_some(value))
}

impl Apply {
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

impl BatchAlgorithm for Apply {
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
        observed(control, |work| {
            let selection = input.selection();
            let rows = selection.len();
            let DataType::Struct(fields) = input.contract().result_type().data_type() else {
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
                        value.append(state.value)?;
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
                input.contract().result_type().data_type(),
                Arc::new(output),
                Box::default(),
            )
            .map_err(|_| internal("signed extremum apply emitted a foreign selection"))
        })
    }
}
