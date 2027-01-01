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
//! Selected BIGINT folds and the Trino checksum share a nullable 64-bit
//! partial. A present zero is a real contribution, including after overflow.

use arrow_array::{
    Array, ArrayRef, Int64Array,
    builder::{BinaryBuilder, Int64Builder},
};
use arrow_schema::DataType;
use novarocks_functions::aggregate_distinct_key::{Bound, DistinctKeys, prepare as prepare_key};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarWork;
use novarocks_functions::aggregate_values::ChecksumHash;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::selected_copy::checked_utf8_output_offset;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use novarocks_value_arrays::hash_eq::PreparedKeyOperations;
use std::sync::Arc;

#[cfg(test)]
mod tests;
use super::aggregate_fold_window::{FoldWindow, observed};
use allocator_api2::boxed::Box as HostBox;

const PRIME: u64 = 0x9E37_79B1_85EB_CA87;

#[derive(Clone, Debug)]
enum Operation {
    And,
    Or,
    Xor,
    Checksum(ChecksumHash),
}

impl Operation {
    fn combine(&self, value: &mut Option<u64>, incoming: u64) {
        *value = Some(match *value {
            None => incoming,
            Some(previous) => match self {
                Self::And => previous & incoming,
                Self::Or => previous | incoming,
                Self::Xor => previous ^ incoming,
                Self::Checksum(_) => previous.wrapping_add(incoming),
            },
        });
    }

    fn is_checksum(&self) -> bool {
        matches!(self, Self::Checksum(_))
    }

    fn emit(
        &self,
        values: impl Iterator<Item = Option<u64>>,
        rows: usize,
        final_result: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        work.flush()?;
        if self.is_checksum() && final_result {
            let mut output =
                BinaryBuilder::with_capacity(rows, rows.saturating_mul(8).min(i32::MAX as usize));
            for value in values {
                work.step()?;
                if let Some(value) = value {
                    checked_utf8_output_offset(output.values_slice().len() + 8)?;
                    output.append_value(value.to_le_bytes());
                } else {
                    output.append_null();
                }
            }
            Ok(Arc::new(output.finish()))
        } else {
            let mut output = Int64Builder::with_capacity(rows);
            for value in values {
                work.step()?;
                output.append_option(value.map(|bits| bits as i64));
            }
            Ok(Arc::new(output.finish()))
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct BitwiseKernel {
    contract: Arc<AggregateCallContract>,
    operation: Operation,
    distinct: Option<PreparedKeyOperations>,
}

pub(crate) struct Update<'a> {
    input: SelectedAggregateUpdateInput<'a, 'a>,
    distinct: Option<Bound<'a>>,
}

#[derive(Default)]
pub(crate) struct BitwiseState {
    value: Option<u64>,
    scratch: Option<HostAggregateAllocator>,
    keys: Option<HostBox<DistinctKeys, HostAggregateAllocator>>,
}

impl BitwiseKernel {
    pub(crate) fn prepare(
        contract: Arc<AggregateCallContract>,
        op: AggregateSemantics,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result = (|| {
            let [FunctionArgumentType::Value(input)] =
                contract.call().selected().argument_types.as_ref()
            else {
                return Err(invalid("bitwise aggregate requires one value argument"));
            };
            if !contract.order_keys().is_empty()
                || contract.call().logical_argument_count() != 1
                || (contract.distinct() && contract.phase() != AggregateKernelPhase::Single)
                || contract
                    .merge_state()
                    .is_some_and(|state| state.intermediate_type.data_type() != &DataType::Int64)
            {
                return Err(invalid(
                    "bitwise aggregate has incompatible channels or phase",
                ));
            }
            let operation = match op {
                AggregateSemantics::BitwiseAnd => Operation::And,
                AggregateSemantics::BitwiseOr => Operation::Or,
                AggregateSemantics::BitwiseXor => Operation::Xor,
                AggregateSemantics::Checksum => Operation::Checksum(
                    ChecksumHash::prepare_observed(input, &mut work)
                        .map_err(compile_failure)?
                        .ok_or_else(|| invalid("checksum requires a typed XX_HASH_64 operation"))?,
                ),
                _ => return Err(invalid("unexpected bitwise aggregate operation")),
            };
            let output = contract.final_type().data_type();
            if operation.is_checksum() {
                if output != &DataType::Binary {
                    return Err(invalid("checksum requires VARBINARY output"));
                }
            } else if input.data_type() != &DataType::Int64 || output != &DataType::Int64 {
                return Err(invalid(
                    "bitwise aggregate requires BIGINT input and output",
                ));
            }
            work.step().map_err(compile_failure)?;
            let distinct = contract
                .distinct()
                .then(|| prepare_key(input, &mut work))
                .transpose()?;
            Ok(Arc::new(Self {
                contract,
                operation,
                distinct,
            }))
        })();
        work.finish_result(result, compile_failure)
    }

    fn contribute(
        &self,
        state: &mut BitwiseState,
        update: &Update<'_>,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        work.step()?;
        let array = update.input.logical_arguments()[0].array();
        if row >= array.len() {
            return Err(internal("bitwise aggregate input address out of bounds"));
        }
        if !self.operation.is_checksum() && array.is_null(row) {
            return Ok(());
        }
        if let Some(bound) = &update.distinct {
            let keys = state
                .keys
                .as_mut()
                .ok_or_else(|| internal("missing aggregate DISTINCT state"))?;
            if !keys.admit(bound, row, work)? {
                return Ok(());
            }
        }
        let contribution = match &self.operation {
            Operation::Checksum(hash) => hash
                .hash(
                    array.as_ref(),
                    row,
                    &mut ScalarWork::new(Some(work)),
                    state.scratch.as_ref(),
                )?
                .unwrap_or(1)
                .wrapping_mul(PRIME),
            _ => read_bigint(array.as_ref(), row)?,
        };
        self.operation.combine(&mut state.value, contribution);
        Ok(())
    }
}

fn read_bigint(array: &dyn Array, row: usize) -> Result<u64, KernelFailure> {
    let values = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| internal("expected a BIGINT carrier for bitwise aggregate"))?;
    Ok(values.value(row) as u64)
}

impl PreparedAggregateKernel for BitwiseKernel {
    type State = BitwiseState;
    type PreparedUpdateBatch<'a> = Update<'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }

    fn supports_local_stages(&self) -> bool {
        self.distinct.is_none()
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
            return Err(invalid("bitwise local stage changed its source binding"));
        }
        Ok(Arc::new(Self {
            contract,
            operation: self.operation.clone(),
            distinct: None,
        }))
    }

    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        if self.distinct.is_some()
            || matches!(&self.operation, Operation::Checksum(hash) if hash.requires_scratch())
        {
            AggregateStateMemoryPolicy::AllocationTracked
        } else {
            AggregateStateMemoryPolicy::FixedZero
        }
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state
            .scratch
            .as_ref()
            .map_or(0, HostAggregateAllocator::metadata_bytes)
            + state
                .keys
                .as_deref()
                .map_or(0, |keys| size_of::<DistinctKeys>() + keys.retained_bytes())
    }

    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        self.create_state_with_allocator(None, control)
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        // A Final stage retains the original memory policy but never hashes.
        if self.memory_policy() == AggregateStateMemoryPolicy::FixedZero
            || !self.contract.phase().consumes_logical_arguments()
        {
            return Ok(BitwiseState::default());
        }
        let scratch = HostAggregateAllocator::try_new(
            allocator.ok_or_else(|| invalid("tracked aggregate requires its host allocator"))?,
        )?;
        let keys = self
            .distinct
            .as_ref()
            .map(|_| {
                HostBox::try_new_in(DistinctKeys::new(scratch.clone()), scratch.clone())
                    .map_err(|_| scratch.take_failure())
            })
            .transpose()?;
        Ok(BitwiseState {
            value: None,
            scratch: Some(scratch),
            keys,
        })
    }

    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
            || input.logical_arguments().len() != 1
            || !input.order_arguments().is_empty()
        {
            return Err(invalid(
                "bitwise aggregate update differs from its checked call",
            ));
        }
        let distinct = self
            .distinct
            .as_ref()
            .map(|operations| {
                observed(control, |work, _| {
                    Bound::bind(operations, input.logical_arguments()[0].array(), work)
                })
            })
            .transpose()?;
        Ok(Update { input, distinct })
    }

    fn update_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        observed(control, |work, _| {
            let row = input
                .input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("bitwise update ordinal outside selection"))?;
            let arg = &input.input.logical_arguments()[0];
            self.contribute(state, input, arg.value_row(ordinal, row), work)
        })
    }

    fn prepare_merge<'a>(
        &'a self,
        input: Self::PreparedMergeBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
            || self.distinct.is_some()
        {
            return Err(invalid("bitwise merge differs from its checked call"));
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
        control.checkpoint(1)?;
        let row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("bitwise merge ordinal outside selection"))?;
        let arg = input.state();
        let address = arg.value_row(ordinal, row);
        let array = arg.array().as_ref();
        if address >= array.len() {
            return Err(internal("bitwise partial address out of bounds"));
        }
        if !array.is_null(address) {
            self.operation
                .combine(&mut state.value, read_bigint(array, address)?);
        }
        Ok(())
    }

    fn build_intermediate<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        let rows = states.len();
        observed(control, |work, _| {
            self.operation
                .emit(states.map(|state| state.value), rows, false, work)
        })
    }
    fn build_final<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        let rows = states.len();
        observed(control, |work, _| {
            self.operation
                .emit(states.map(|state| state.value), rows, true, work)
        })
    }
}

impl FoldWindow for BitwiseKernel {
    type Output = Option<u64>;

    fn reset(
        &self,
        state: &mut Self::State,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        state.value = None;
        if let Some(keys) = &mut state.keys {
            keys.clear(work)?;
        }
        Ok(())
    }

    fn accumulate(
        &self,
        state: &mut Self::State,
        update: &Update<'_>,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        _: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let arg = &update.input.logical_arguments()[0];
        self.contribute(state, update, arg.value_row(row, row), work)
    }

    fn output(&self, state: &Self::State) -> Self::Output {
        state.value
    }

    fn binary_bytes(&self, value: Self::Output) -> Option<usize> {
        self.operation
            .is_checksum()
            .then_some(if value.is_some() { 8 } else { 0 })
    }

    fn emit_window(
        &self,
        values: impl ExactSizeIterator<Item = Self::Output>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let rows = values.len();
        self.operation.emit(values, rows, true, work)
    }
}
