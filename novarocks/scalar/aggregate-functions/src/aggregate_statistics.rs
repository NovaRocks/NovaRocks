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

//! Fixed-size statistical aggregates. The selected overload owns both the
//! partial layout and the final width, including when used as a window.

use super::aggregate_basic_owner::{self, Fold};
use super::aggregate_fold_window::{self, FoldWindow, observed};
use super::registration::{self, Aggregate};
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float32Array, Float64Array, Int64Array,
    builder::{BinaryBuilder, Float32Builder, Float64Builder},
};
use arrow_schema::DataType;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::selected_copy::checked_utf8_output_offset;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::sync::Arc;

mod moments;
mod regression;
mod state;
#[cfg(test)]
mod tests;
use state::{State, Statistic};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use AggregateSemantics::*;
    use DataType::{Float32, Float64, Int64};
    for (name, meaning, description) in [
        (
            "var_samp",
            UnivariateMoment,
            "Returns the sample variance of the argument",
        ),
        (
            "variance",
            UnivariateMoment,
            "Returns the sample variance of the argument",
        ),
        (
            "var_pop",
            UnivariateMoment,
            "Returns the population variance of the argument",
        ),
        (
            "stddev",
            UnivariateMoment,
            "Returns the sample standard deviation of the argument",
        ),
        (
            "stddev_samp",
            UnivariateMoment,
            "Returns the sample standard deviation of the argument",
        ),
        (
            "stddev_pop",
            UnivariateMoment,
            "Returns the population standard deviation of the argument",
        ),
        ("corr", BivariateMoment, ""),
        ("covar_pop", BivariateMoment, ""),
        ("covar_samp", BivariateMoment, ""),
        ("geometric_mean", GeometricMean, ""),
        ("skewness", Skewness, "Returns the skewness of the argument"),
        (
            "kurtosis",
            Kurtosis,
            "Returns the (excess) kurtosis of the argument",
        ),
        ("regr_slope", RegressionSlope, ""),
        ("regr_intercept", RegressionIntercept, ""),
    ] {
        let mut entries = Vec::new();
        let mut add = |arity, signature, input, display| -> Result<(), FunctionCatalogError> {
            entries.push(
                Aggregate::exact(name, arity, signature)
                    .meaning(meaning)
                    .uniform(input)
                    .display(display)
                    .description(description)
                    .installed(
                        aggregate_basic_owner::effects(),
                        PureKernelAbi::AggregateWindowV1,
                    )?,
            );
            Ok(())
        };
        if matches!(
            meaning,
            RegressionSlope | RegressionIntercept | BivariateMoment
        ) {
            add(
                2,
                "(double,double)->double",
                &Float64,
                &[("double, double", "double")],
            )?;
            add(2, "(real,real)->real", &Float32, &[("real, real", "real")])?;
        } else {
            add(1, "(bigint)->double", &Int64, &[("bigint", "double")])?;
            add(1, "(double)->double", &Float64, &[("double", "double")])?;
            if meaning == GeometricMean {
                add(1, "(real)->real", &Float32, &[("real", "real")])?;
            }
        }
        let (declaration, resolver) = registration::parts(entries)?;
        let definition = match meaning {
            UnivariateMoment | BivariateMoment => {
                aggregate_basic_owner::definition(name, declaration, resolver)?
            }
            _ => aggregate_basic_owner::build(
                name,
                declaration,
                resolver,
                Statistic::empty(meaning),
            )?,
        };
        builder.register(definition)?;
    }
    Ok(())
}

impl Fold for Statistic {
    type Kernel = Kernel;
    fn arity(self) -> usize {
        if matches!(self, Self::Slope(_) | Self::Intercept(_)) {
            2
        } else {
            1
        }
    }
    fn supports_distinct(self) -> bool {
        true
    }

    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        work: &mut CompileCheckpoints<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Kernel>, KernelFailure> {
        work.step().map_err(compile_failure)?;
        if contract.intermediate_type().data_type() != &DataType::Binary
            || !matches!(
                contract.final_type().data_type(),
                DataType::Float32 | DataType::Float64
            )
            || contract.distinct() && contract.phase() != AggregateKernelPhase::Single
        {
            return Err(invalid(
                "incompatible statistical aggregate state, result or phase",
            ));
        }
        Ok(Arc::new(Kernel {
            contract,
            initial: self,
        }))
    }

    fn window(
        aggregate: Arc<Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        aggregate_fold_window::prepare_window(aggregate, contract, control)
    }
}

#[derive(Debug)]
pub(super) struct Kernel {
    contract: Arc<AggregateCallContract>,
    initial: Statistic,
}

// Preserve the full BIGINT key even when different integers round to the same DOUBLE.
#[derive(Clone, Copy)]
enum Column<'a> {
    Bigint(&'a Int64Array),
    Real(&'a Float32Array),
    Double(&'a Float64Array),
}

impl<'a> Column<'a> {
    fn bind(array: &'a ArrayRef) -> Result<Self, KernelFailure> {
        let values = array.as_any();
        match array.data_type() {
            DataType::Int64 => values.downcast_ref().map(Self::Bigint),
            DataType::Float32 => values.downcast_ref().map(Self::Real),
            DataType::Float64 => values.downcast_ref().map(Self::Double),
            _ => None,
        }
        .ok_or_else(|| internal("unexpected statistical aggregate carrier"))
    }

    fn read(self, row: usize) -> Option<(f64, u64)> {
        use novarocks_scalar_types::{canonical_f32_bits, canonical_f64_bits};
        match self {
            Self::Bigint(a) => a
                .is_valid(row)
                .then(|| (a.value(row) as f64, a.value(row) as u64)),
            Self::Real(a) => a
                .is_valid(row)
                .then(|| (a.value(row) as f64, canonical_f32_bits(a.value(row)) as u64)),
            Self::Double(a) => a
                .is_valid(row)
                .then(|| (a.value(row), canonical_f64_bits(a.value(row)))),
        }
    }
}

pub(super) struct Update<'a> {
    input: SelectedAggregateUpdateInput<'a, 'a>,
    first: Column<'a>,
    second: Option<Column<'a>>,
}

impl Kernel {
    fn contribute(
        &self,
        state: &mut State,
        batch: &Update<'_>,
        ordinal: usize,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        work.step()?;
        let args = batch.input.logical_arguments();
        let Some((first, key)) = batch.first.read(args[0].value_row(ordinal, row)) else {
            return Ok(());
        };
        let (second, second_key) = if let Some(column) = batch.second {
            let Some(x) = column.read(args[1].value_row(ordinal, row)) else {
                return Ok(());
            };
            x
        } else {
            (0.0, 0)
        };
        if state.admit([key, second_key], work)? {
            state.update(first, second)?;
        }
        Ok(())
    }

    fn emit(
        &self,
        values: impl ExactSizeIterator<Item = Option<f64>>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        work.flush()?;
        if self.contract.final_type().data_type() == &DataType::Float32 {
            let mut output = Float32Builder::with_capacity(values.len());
            for value in values {
                work.step()?;
                // Regression checks finiteness in DOUBLE, before REAL narrowing.
                output.append_option(value.map(|v| v as f32));
            }
            Ok(Arc::new(output.finish()))
        } else {
            let mut output = Float64Builder::with_capacity(values.len());
            for value in values {
                work.step()?;
                output.append_option(value);
            }
            Ok(Arc::new(output.finish()))
        }
    }
}

impl PreparedAggregateKernel for Kernel {
    type State = State;
    type PreparedUpdateBatch<'a> = Update<'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn supports_local_stages(&self) -> bool {
        !self.contract.distinct()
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
            return Err(invalid(
                "statistical local stage changed its source binding",
            ));
        }
        Ok(Arc::new(Self {
            contract,
            initial: self.initial,
        }))
    }

    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        if self.contract.distinct() {
            AggregateStateMemoryPolicy::AllocationTracked
        } else {
            AggregateStateMemoryPolicy::FixedZero
        }
    }
    fn retained_bytes(&self, state: &State) -> usize {
        state.retained_bytes()
    }
    fn create_state(&self, control: &dyn KernelEvaluationControl) -> Result<State, KernelFailure> {
        self.create_state_with_allocator(None, control)
    }
    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<State, KernelFailure> {
        control.checkpoint(0)?;
        let allocator = if self.contract.distinct() {
            Some(HostAggregateAllocator::try_new(allocator.ok_or_else(
                || invalid("DISTINCT statistics require a host allocator"),
            )?)?)
        } else {
            None
        };
        State::new(self.initial, allocator)
    }

    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Update<'a>, KernelFailure> {
        control.checkpoint(0)?;
        let args = input.logical_arguments();
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
            || args.len() != self.initial.arity()
            || !input.order_arguments().is_empty()
        {
            return Err(invalid("statistical update differs from its checked call"));
        }
        Ok(Update {
            input,
            first: Column::bind(args[0].array())?,
            second: args
                .get(1)
                .map(|arg| Column::bind(arg.array()))
                .transpose()?,
        })
    }

    fn update_row<'a>(
        &self,
        state: &mut State,
        input: &Update<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        observed(control, |work, _| {
            let row = input
                .input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("statistical update ordinal outside selection"))?;
            self.contribute(state, input, ordinal, row, work)
        })
    }

    fn prepare_merge<'a>(
        &'a self,
        input: SelectedAggregateMergeInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
            || self.contract.distinct()
        {
            return Err(invalid("statistical merge differs from its checked call"));
        }
        Ok(input)
    }

    fn merge_row<'a>(
        &self,
        state: &mut State,
        input: &Self::PreparedMergeBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("statistical merge ordinal outside selection"))?;
        let arg = input.state();
        let address = arg.value_row(ordinal, row);
        let values = arg
            .array()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| internal("expected a binary statistical state"))?;
        if values.is_valid(address) {
            state.merge(values.value(address))?;
        }
        Ok(())
    }

    fn build_intermediate<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s State>,
    {
        observed(control, |work, _| {
            let mut output = BinaryBuilder::with_capacity(states.len(), 0);
            for state in states {
                work.step()?;
                state.append(&mut output)?;
            }
            Ok(Arc::new(output.finish()) as ArrayRef)
        })
    }

    fn build_final<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s State>,
    {
        observed(control, |work, _| {
            self.emit(states.map(State::result), work)
        })
    }
}

impl FoldWindow for Kernel {
    type Output = Option<f64>;
    fn reset(
        &self,
        state: &mut State,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        state.reset(self.initial, work)
    }
    fn accumulate(
        &self,
        state: &mut State,
        update: &Update<'_>,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        _: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        self.contribute(state, update, row, row, work)
    }
    fn output(&self, state: &State) -> Self::Output {
        state.result()
    }
    fn emit_window(
        &self,
        values: impl ExactSizeIterator<Item = Self::Output>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.emit(values, work)
    }
}
