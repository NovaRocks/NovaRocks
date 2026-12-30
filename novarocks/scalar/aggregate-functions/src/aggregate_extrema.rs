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

//! Fixed-width and composite extrema share the original four phases.
//! Variable-width retained state belongs to its own kernel.

use arrow_array::ArrayRef;
use arrow_schema::DataType;
pub use novarocks_functions::aggregate_values::aggregate_extrema::*;
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use novarocks_scalar_types::TemporalType;
use std::{cmp::Ordering, sync::Arc};

#[derive(Debug)]
pub(super) struct ExtremaKernel {
    pub(super) contract: Arc<AggregateCallContract>,
    pub(super) operation: ExtremaOperation,
}

#[derive(Debug)]
pub(super) struct CompositeExtrema {
    pub(super) contract: Arc<AggregateCallContract>,
    pub(super) operation: ExtremaOperation,
    pub(super) order: Arc<ExtremaOrder>,
}

impl CompositeExtrema {
    pub(super) fn update(
        &self,
        state: &mut CompositeWinner,
        argument: EvaluatedArgument<'_>,
        ordinal: usize,
        row: Option<usize>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let row = row.ok_or_else(|| invalid("MIN/MAX selected ordinal is out of bounds"))?;
        let address = argument.value_row(ordinal, row);
        state.consider(
            (argument.array().as_ref(), address),
            &self.order,
            self.operation,
            control,
        )
    }
}

pub(super) fn supported_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Timestamp(..)
            | DataType::FixedSizeBinary(16)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    )
}
fn update(
    state: &mut Option<ExtremaValue>,
    value: Option<ExtremaValue>,
    operation: ExtremaOperation,
    temporal: Option<TemporalType>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    let Some(value) = value else {
        return Ok(());
    };
    let comparison = state
        .map(|current| compare_extrema(value, current, operation, temporal, work))
        .transpose()?;
    let replace = comparison.is_none_or(|order| {
        order
            == match operation {
                ExtremaOperation::Min => Ordering::Less,
                ExtremaOperation::Max => Ordering::Greater,
            }
    });
    work.step()?;
    if replace {
        *state = Some(value);
    }
    Ok(())
}

impl ExtremaKernel {
    fn source_type(&self) -> &FunctionValueType {
        self.contract
            .logical_argument_types()
            .next()
            .expect("checked MIN/MAX logical value channel")
    }

    fn merge_type(&self) -> Result<&FunctionValueType, KernelFailure> {
        self.contract
            .state_input_type()
            .ok_or_else(|| invalid("MIN/MAX merge is missing its exact state input type"))
    }
}

impl PreparedAggregateKernel for ExtremaKernel {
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
            operation: self.operation,
        }))
    }
    type State = Option<ExtremaValue>;
    type PreparedUpdateBatch<'batch> = SelectedAggregateUpdateInput<'batch, 'batch>;
    type PreparedMergeBatch<'batch> = SelectedAggregateMergeInput<'batch, 'batch>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::FixedZero
    }
    fn retained_bytes(&self, _: &Self::State) -> usize {
        0
    }
    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        observed(control, |work| {
            work.step()?;
            Ok(None)
        })
    }
    fn prepare_update<'batch>(
        &'batch self,
        input: Self::PreparedUpdateBatch<'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'batch>, KernelFailure> {
        observed(control, |work| {
            let valid = std::ptr::eq(input.contract(), self.contract.as_ref())
                && self.contract.phase().consumes_logical_arguments()
                && input.logical_arguments().len() == 1
                && input.order_arguments().is_empty();
            work.step()?;
            if !valid {
                return Err(invalid(
                    "MIN/MAX update differs from its exact phase or channels",
                ));
            }
            let concrete = class(
                input.logical_arguments()[0].array().as_ref(),
                self.source_type(),
            );
            work.step()?;
            if !concrete {
                return Err(internal(
                    "MIN/MAX update carrier has a foreign concrete array class",
                ));
            }
            Ok(input)
        })
    }
    fn update_row<'batch>(
        &self,
        state: &mut Self::State,
        prepared: &Self::PreparedUpdateBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        observed(control, |work| {
            let row = prepared.selection().row(ordinal);
            work.step()?;
            let row =
                row.ok_or_else(|| invalid("MIN/MAX selected update ordinal is out of bounds"))?;
            let argument = prepared.logical_arguments()[0];
            let address = argument.value_row(ordinal, row);
            let source = self.source_type();
            let value = read(argument.array().as_ref(), address, source, work)?;
            update(
                state,
                value,
                self.operation,
                source.value_type().temporal(),
                work,
            )
        })
    }
    fn prepare_merge<'batch>(
        &'batch self,
        input: Self::PreparedMergeBatch<'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'batch>, KernelFailure> {
        observed(control, |work| {
            let valid = std::ptr::eq(input.contract(), self.contract.as_ref())
                && !self.contract.phase().consumes_logical_arguments();
            work.step()?;
            if !valid {
                return Err(invalid("MIN/MAX merge differs from its exact phase"));
            }
            let concrete = class(input.state().array().as_ref(), self.merge_type()?);
            work.step()?;
            if !concrete {
                return Err(internal(
                    "MIN/MAX merge carrier has a foreign concrete array class",
                ));
            }
            Ok(input)
        })
    }
    fn merge_row<'batch>(
        &self,
        state: &mut Self::State,
        prepared: &Self::PreparedMergeBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        observed(control, |work| {
            let row = prepared.selection().row(ordinal);
            work.step()?;
            let row =
                row.ok_or_else(|| invalid("MIN/MAX selected merge ordinal is out of bounds"))?;
            let argument = prepared.state();
            let source = self.merge_type()?;
            let value = read(
                argument.array().as_ref(),
                argument.value_row(ordinal, row),
                source,
                work,
            )?;
            update(
                state,
                value,
                self.operation,
                source.value_type().temporal(),
                work,
            )
        })
    }
    fn build_intermediate<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        build(states, self.contract.intermediate_type(), control)
    }
    fn build_final<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        build(states, self.contract.final_type(), control)
    }
}
#[cfg(test)]
#[path = "aggregate_extrema_tests.rs"]
mod tests;
