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
    Array, ArrayRef, BooleanArray, Decimal128Array, FixedSizeBinaryArray, Float64Array, Int64Array,
    StructArray,
    builder::{
        BooleanBuilder, Decimal128Builder, FixedSizeBinaryBuilder, Float64Builder, Int64Builder,
    },
};
use arrow_schema::DataType;
use novarocks_functions::{authoring::BatchAlgorithm, *};
use std::{alloc::Layout, sync::Arc};

#[path = "repair_average.rs"]
mod repair_average;
#[path = "repair_rows.rs"]
mod repair_rows;

pub(super) struct Numeric {
    pub(super) maintenance: Option<AggregateMaintenanceContract>,
    pub(super) route: MvNumericKernel,
}
fn sum_width(contract: &AggregateMaintenanceContract) -> Result<i32, KernelFailure> {
    match contract.numeric_empty_state()? {
        AggregateNumericState::SumI128 { .. } => Ok(16),
        AggregateNumericState::SumI256 { .. } => Ok(32),
        _ => Err(invalid("selected MV state is not SUM")),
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

fn sum_state_at(
    contract: &AggregateMaintenanceContract,
    sum: (&ArrayRef, usize),
    non_nulls: i64,
) -> Result<AggregateNumericState, KernelFailure> {
    let (array, row) = sum;
    match contract.numeric_empty_state()? {
        AggregateNumericState::SumI128 { .. } => Ok(AggregateNumericState::SumI128 {
            sum: ExactSumI128V1::decode(fixed_at(array, row)?),
            non_nulls,
        }),
        AggregateNumericState::SumI256 { .. } => Ok(AggregateNumericState::SumI256 {
            sum: ExactSumI256V1::decode(fixed_at(array, row)?),
            non_nulls,
        }),
        _ => Err(invalid("selected MV state is not SUM")),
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
enum FinalValues {
    Boolean(BooleanBuilder),
    Integer(Int64Builder),
    Decimal(Decimal128Builder),
    LargeInt(FixedSizeBinaryBuilder),
}

impl FinalValues {
    fn try_new(data: &DataType, len: usize) -> Result<Self, KernelFailure> {
        Ok(match data {
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(len)),
            DataType::Int64 => {
                Layout::array::<i64>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
                Self::Integer(Int64Builder::with_capacity(len))
            }
            DataType::Decimal128(..) => {
                Layout::array::<i128>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
                Self::Decimal(Decimal128Builder::with_capacity(len).with_data_type(data.clone()))
            }
            DataType::FixedSizeBinary(16) => {
                Layout::array::<[u8; 16]>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
                Self::LargeInt(FixedSizeBinaryBuilder::with_capacity(len, 16))
            }
            _ => return Err(invalid("MV state finalizer has a different result type")),
        })
    }

    fn append(&mut self, value: AggregateNumericResult) -> Result<(), KernelFailure> {
        match (self, value) {
            (Self::Boolean(builder), AggregateNumericResult::Boolean(value)) => {
                builder.append_option(value)
            }
            (Self::Integer(builder), AggregateNumericResult::BigInt(value)) => {
                builder.append_option(value)
            }
            (Self::Decimal(builder), AggregateNumericResult::Decimal128(value)) => {
                builder.append_option(value)
            }
            (Self::LargeInt(builder), AggregateNumericResult::LargeInt(Some(bytes))) => {
                builder.append_value(bytes).map_err(arrow_extent)?
            }
            (Self::LargeInt(builder), AggregateNumericResult::LargeInt(None)) => {
                builder.append_null()
            }
            _ => {
                return Err(internal(
                    "MV state finalizer computed a different result type",
                ));
            }
        }
        Ok(())
    }
    fn finish(self) -> ArrayRef {
        match self {
            Self::Boolean(mut builder) => Arc::new(builder.finish()),
            Self::Integer(mut builder) => Arc::new(builder.finish()),
            Self::Decimal(mut builder) => Arc::new(builder.finish()),
            Self::LargeInt(mut builder) => Arc::new(builder.finish()),
        }
    }
}

impl BatchAlgorithm for Numeric {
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
            let values = match self.route {
                MvNumericKernel::SumFinalize
                | MvNumericKernel::AvgDecimalFinalize
                | MvNumericKernel::BoolAndFinalize
                | MvNumericKernel::BoolOrFinalize => self.finish_numeric(input, work)?,
                MvNumericKernel::AvgBigintProve => prove_bigint_average(input, work)?,
                MvNumericKernel::AvgBigintPrevious => repair_average::check_previous(input, work)?,
                MvNumericKernel::DistinctRepairReceipt => finish_distinct_repair(input, work)?,
                MvNumericKernel::RepairRowsReceipt => repair_rows::finish(input, work)?,
                MvNumericKernel::BoolApply => self.apply_boolean(input, work)?,
                MvNumericKernel::SumApply | MvNumericKernel::AvgDecimalApply => {
                    self.apply_sum(input, work)?
                }
                MvNumericKernel::CountApply | MvNumericKernel::GroupCountApply => {
                    self.apply_count(input, work)?
                }
                _ => return Err(invalid("MV numeric scalar has an aggregate route")),
            };
            SelectedValues::try_new(
                input.selection(),
                input.contract().result_type().data_type(),
                values,
                Box::default(),
            )
            .map_err(|_| internal("MV numeric scalar returned a different selected layout"))
        })
    }
}

impl Numeric {
    fn finish_numeric(
        &self,
        input: ScalarCallInput<'_, '_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let [first, second, group_rows, _original_type] = input.arguments() else {
            return Err(invalid(
                "MV state finalizer received a different exact argument layout",
            ));
        };
        let maintenance = self
            .maintenance
            .as_ref()
            .ok_or_else(|| internal("MV numeric finalizer has no state contract"))?;
        let selection = input.selection();
        let result_type = input.contract().result_type().data_type();
        work.flush()?;
        let mut output = FinalValues::try_new(result_type, selection.len())?;
        for (ordinal, batch_row) in selection.iter().enumerate() {
            work.step()?;
            let count = count_at(second.array(), second.value_row(ordinal, batch_row))?;
            let group_rows =
                count_at(group_rows.array(), group_rows.value_row(ordinal, batch_row))?;
            let address = first.value_row(ordinal, batch_row);
            let state = if result_type == &DataType::Boolean {
                AggregateNumericState::Boolean {
                    true_count: count_at(first.array(), address)?,
                    false_count: count,
                }
            } else {
                sum_state_at(maintenance, (first.array(), address), count)?
            };
            output.append(
                maintenance
                    .finish_numeric(state, group_rows)
                    .map_err(maintenance_failure)?,
            )?;
        }
        work.flush()?;
        Ok(output.finish())
    }

    fn apply_count(
        &self,
        input: ScalarCallInput<'_, '_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let selection = input.selection();
        Layout::array::<i64>(selection.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let mut output = Int64Builder::with_capacity(selection.len());
        for (ordinal, batch_row) in selection.iter().enumerate() {
            work.step()?;
            let value = |arg: EvaluatedArgument<'_>| {
                nullable_count_at(arg.array(), arg.value_row(ordinal, batch_row))
            };
            let required = |arg: EvaluatedArgument<'_>| {
                count_at(arg.array(), arg.value_row(ordinal, batch_row))
            };
            let count = match (self.route, input.arguments()) {
                (MvNumericKernel::GroupCountApply, [old, added, removed]) => {
                    apply_group_count_transition(
                        value(*old)?.unwrap_or(0),
                        required(*added)?,
                        required(*removed)?,
                    )
                }
                (MvNumericKernel::CountApply, [old_count, old_rows, added, removed, new_rows]) => {
                    let old_count = value(*old_count)?;
                    let old_rows = value(*old_rows)?;
                    if old_count.is_some() != old_rows.is_some() {
                        return Err(invalid(
                            "COUNT old group lanes disagree about group presence",
                        ));
                    }
                    apply_count_transition(
                        old_count.unwrap_or(0),
                        old_rows.unwrap_or(0),
                        required(*added)?,
                        required(*removed)?,
                        required(*new_rows)?,
                    )
                }
                _ => {
                    return Err(invalid(
                        "MV count transition has a different exact argument layout",
                    ));
                }
            }
            .map_err(maintenance_failure)?;
            output.append_value(count);
        }
        work.flush()?;
        Ok(Arc::new(output.finish()))
    }

    fn apply_sum(
        &self,
        input: ScalarCallInput<'_, '_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let [
            old_sum,
            old_count,
            old_rows,
            delta_sum,
            added,
            removed,
            new_rows,
            _original,
        ] = input.arguments()
        else {
            return Err(invalid(
                "MV SUM transition has a different exact argument layout",
            ));
        };
        let maintenance = self
            .maintenance
            .as_ref()
            .ok_or_else(|| internal("SUM has no state contract"))?;
        let DataType::Struct(fields) = input.contract().result_type().data_type() else {
            return Err(invalid("MV SUM transition requires its exact result ROW"));
        };
        let width = sum_width(maintenance)?;
        let selection = input.selection();
        let len = selection.len();
        Layout::array::<i64>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
        Layout::from_size_align(
            len.checked_mul(width as usize)
                .ok_or(KernelFailure::ResourceExhausted)?,
            1,
        )
        .map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let mut sum = FixedSizeBinaryBuilder::with_capacity(len, width);
        let mut counts = Int64Builder::with_capacity(len);
        for (ordinal, batch_row) in selection.iter().enumerate() {
            work.step()?;
            let address = |arg: &EvaluatedArgument<'_>| arg.value_row(ordinal, batch_row);
            let required = |arg: &EvaluatedArgument<'_>| count_at(arg.array(), address(arg));
            let prior_count = nullable_count_at(old_count.array(), address(old_count))?;
            let prior_rows = nullable_count_at(old_rows.array(), address(old_rows))?;
            let sum_row = address(old_sum);
            if sum_row >= old_sum.array().len() {
                return Err(invalid(
                    "MV prior sum address is outside its selected carrier",
                ));
            }
            let prior_present = !old_sum.array().is_null(sum_row);
            let old = match (prior_present, prior_count, prior_rows) {
                (false, None, None) => maintenance.numeric_empty_state()?,
                (true, Some(prior_count), Some(_)) => {
                    sum_state_at(maintenance, (old_sum.array(), sum_row), prior_count)?
                }
                _ => return Err(invalid("SUM old group lanes disagree about group presence")),
            };
            let signed = sum_delta_at(
                maintenance,
                (delta_sum.array(), address(delta_sum)),
                required(added)?,
                required(removed)?,
            )?;
            let mut delta = maintenance.numeric_delta()?;
            delta.merge_sum_delta(signed).map_err(maintenance_failure)?;
            let next = delta
                .apply(old, prior_rows.unwrap_or(0), required(new_rows)?)
                .map_err(maintenance_failure)?;
            match next {
                AggregateNumericState::SumI128 {
                    sum: value,
                    non_nulls,
                } => {
                    sum.append_value(value.encode()).map_err(arrow_extent)?;
                    counts.append_value(non_nulls);
                }
                AggregateNumericState::SumI256 {
                    sum: value,
                    non_nulls,
                } => {
                    sum.append_value(value.encode()).map_err(arrow_extent)?;
                    counts.append_value(non_nulls);
                }
                _ => {
                    return Err(internal(
                        "MV SUM transition computed a different state domain",
                    ));
                }
            }
        }
        work.flush()?;
        let result = StructArray::try_new(
            fields.clone(),
            vec![Arc::new(sum.finish()), Arc::new(counts.finish())],
            None,
        )
        .map_err(arrow_extent)?;
        Ok(Arc::new(result))
    }

    fn apply_boolean(
        &self,
        input: ScalarCallInput<'_, '_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let [
            old_true,
            old_false,
            old_rows,
            add_true,
            remove_true,
            add_false,
            remove_false,
            new_rows,
        ] = input.arguments()
        else {
            return Err(invalid(
                "MV Boolean transition has a different exact argument layout",
            ));
        };
        let DataType::Struct(fields) = input.contract().result_type().data_type() else {
            return Err(invalid(
                "MV Boolean transition requires its exact result ROW",
            ));
        };
        let selection = input.selection();
        let len = selection.len();
        Layout::array::<i64>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let mut true_counts = Int64Builder::with_capacity(len);
        let mut false_counts = Int64Builder::with_capacity(len);
        for (ordinal, batch_row) in selection.iter().enumerate() {
            work.step()?;
            let address = |arg: &EvaluatedArgument<'_>| arg.value_row(ordinal, batch_row);
            let optional =
                |arg: &EvaluatedArgument<'_>| nullable_count_at(arg.array(), address(arg));
            let required = |arg: &EvaluatedArgument<'_>| count_at(arg.array(), address(arg));
            let (old, rows) = match (
                optional(old_true)?,
                optional(old_false)?,
                optional(old_rows)?,
            ) {
                (None, None, None) => ([0, 0], 0),
                (Some(true_count), Some(false_count), Some(rows)) => {
                    ([true_count, false_count], rows)
                }
                _ => {
                    return Err(KernelFailure::from_domain(
                        AggregateStateInconsistency::InvalidBooleanCounts,
                    ));
                }
            };
            let [true_count, false_count] = apply_boolean_transition(
                old,
                rows,
                [required(add_true)?, required(add_false)?],
                [required(remove_true)?, required(remove_false)?],
                required(new_rows)?,
            )
            .map_err(maintenance_failure)?;
            true_counts.append_value(true_count);
            false_counts.append_value(false_count);
        }
        work.flush()?;
        let result = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(true_counts.finish()),
                Arc::new(false_counts.finish()),
            ],
            None,
        )
        .map_err(arrow_extent)?;
        Ok(Arc::new(result))
    }
}

fn nullable_count_at(array: &ArrayRef, row: usize) -> Result<Option<i64>, KernelFailure> {
    let array = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|array| row < array.len())
        .ok_or_else(|| invalid("MV state requires a selected BIGINT count lane"))?;
    Ok((!array.is_null(row)).then(|| array.value(row)))
}

fn finish_distinct_repair(
    input: ScalarCallInput<'_, '_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let [
        global,
        touched,
        repaired,
        expected,
        previous,
        demand,
        repair_rows,
        repair_value,
    ] = input.arguments()
    else {
        return Err(invalid(
            "distinct repair receipt has a different exact argument layout",
        ));
    };
    let global_values = global
        .array()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| invalid("distinct repair receipt requires a BOOLEAN global flag"))?;
    let selection = input.selection();
    Layout::array::<i64>(selection.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut result = Int64Builder::with_capacity(selection.len());
    for (ordinal, batch_row) in selection.iter().enumerate() {
        work.step()?;
        let global_row = global.value_row(ordinal, batch_row);
        if global_row >= global_values.len() || global_values.is_null(global_row) {
            return Err(invalid(
                "distinct repair receipt has a NULL or missing global flag",
            ));
        }
        let required =
            |arg: EvaluatedArgument<'_>| count_at(arg.array(), arg.value_row(ordinal, batch_row));
        let optional = |arg: EvaluatedArgument<'_>| {
            nullable_count_at(arg.array(), arg.value_row(ordinal, batch_row))
        };
        let receipt = DistinctRepairReceipt {
            global: global_values.value(global_row),
            touched_count: required(*touched)?,
            repaired_count: required(*repaired)?,
            expected_rows: optional(*expected)?,
            checked_previous: optional(*previous)?,
            needs_repair: optional(*demand)?,
            repair_rows: optional(*repair_rows)?,
            repair_value: optional(*repair_value)?,
        };
        result.append_option(settle_distinct_repair(receipt).map_err(KernelFailure::from_domain)?);
    }
    work.flush()?;
    Ok(Arc::new(result.finish()))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DistinctRepairReceipt {
    global: bool,
    touched_count: i64,
    repaired_count: i64,
    expected_rows: Option<i64>,
    checked_previous: Option<i64>,
    needs_repair: Option<i64>,
    repair_rows: Option<i64>,
    repair_value: Option<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RepairReceiptFailure {
    InvalidReceipt,
    UnexpectedRepair,
    MissingRepair,
    MismatchingRows,
}

impl std::fmt::Display for RepairReceiptFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidReceipt => "distinct aggregate repair has an inconsistent group receipt",
            Self::UnexpectedRepair => {
                "distinct aggregate repair returned a group outside its scope"
            }
            Self::MissingRepair => "distinct aggregate repair omitted a required group",
            Self::MismatchingRows => {
                "distinct aggregate repair contradicts the checked group cardinality"
            }
        })
    }
}

impl std::error::Error for RepairReceiptFailure {}

impl novarocks_failure_types::FailureProjection for RepairReceiptFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        FailureFact::new(
            FailureClass::Data,
            FailureReason::new(domain::KERNEL, std::num::NonZeroU16::new(612).unwrap()),
        )
    }
}

impl novarocks_failure_types::OuterFailureProjection for RepairReceiptFailure {}

fn settle_distinct_repair(
    receipt: DistinctRepairReceipt,
) -> Result<Option<i64>, RepairReceiptFailure> {
    use RepairReceiptFailure::*;
    let repair = match (
        receipt.repaired_count,
        receipt.repair_rows,
        receipt.repair_value,
    ) {
        (0, None, None) => None,
        (1, Some(rows), Some(value)) if (0..=rows).contains(&value) => Some((rows, value)),
        _ => return Err(InvalidReceipt),
    };
    let (expected, previous, changed) = match (
        receipt.touched_count,
        receipt.expected_rows,
        receipt.checked_previous,
        receipt.needs_repair,
    ) {
        (0, None, None, None) if receipt.global && repair == Some((0, 0)) => return Ok(None),
        (0, None, None, None) => return Err(UnexpectedRepair),
        (1, Some(expected), Some(previous), Some(flag))
            if expected >= 0 && previous >= 0 && (flag == 0 || flag == 1) =>
        {
            (expected, previous, flag == 1)
        }
        _ => return Err(InvalidReceipt),
    };
    if !changed {
        if repair.is_some() && !(receipt.global && repair == Some((0, 0))) {
            return Err(UnexpectedRepair);
        }
        if previous > expected {
            return Err(MismatchingRows);
        }
        return Ok(Some(previous));
    }
    match repair {
        Some((observed, _)) if observed != expected => Err(MismatchingRows),
        Some((0, _)) if !receipt.global => Err(InvalidReceipt),
        Some((_, value)) => Ok(Some(value)),
        None if !receipt.global && expected == 0 => Ok(Some(0)),
        None => Err(MissingRepair),
    }
}

fn prove_bigint_average(
    input: ScalarCallInput<'_, '_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let [original, count, magnitudes] = input.arguments() else {
        return Err(invalid(
            "MV BIGINT AVG proof requires its exact argument layout",
        ));
    };
    let values = original
        .array()
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| invalid("MV BIGINT AVG proof requires the original DOUBLE value"))?;
    let sums = magnitudes
        .array()
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| invalid("MV BIGINT AVG proof requires exact decimal magnitudes"))?;
    let selection = input.selection();
    Layout::array::<f64>(selection.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut result = Float64Builder::with_capacity(selection.len());
    let inconsistent =
        || KernelFailure::from_domain(AggregateStateInconsistency::InvalidAverageEvidence);
    for (ordinal, row) in selection.iter().enumerate() {
        work.step()?;
        let count = count_at(count.array(), count.value_row(ordinal, row))?;
        let value_row = original.value_row(ordinal, row);
        let sum_row = magnitudes.value_row(ordinal, row);
        if value_row >= values.len() || sum_row >= sums.len() || count < 0 {
            return Err(inconsistent());
        }
        if count == 0 {
            if !values.is_null(value_row) || !sums.is_null(sum_row) {
                return Err(inconsistent());
            }
            result.append_null();
            continue;
        }
        if values.is_null(value_row) || sums.is_null(sum_row) {
            return Err(inconsistent());
        }
        let value = values.value(value_row);
        let magnitude = sums.value(sum_row);
        let maximum_magnitude = i128::from(count) * (1_i128 << 63);
        if !value.is_finite() || !(0..=maximum_magnitude).contains(&magnitude) {
            return Err(inconsistent());
        }
        // With at most two values, every legal order adds the same two
        // rounded operands. Otherwise this absolute bound makes every input
        // conversion and every partial sum exact in binary64.
        if count > 2 && magnitude > (1_i128 << 53) {
            return Err(KernelFailure::from_domain(
                BigintAverageReproducibilityUnproven,
            ));
        }
        result.append_value(value);
    }
    work.flush()?;
    Ok(Arc::new(result.finish()))
}
