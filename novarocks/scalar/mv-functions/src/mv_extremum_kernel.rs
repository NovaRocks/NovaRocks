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

//! Complete-state MIN/MAX over the ordinary fixed and byte storage owners.

use arrow_array::{Array, ArrayRef, Int64Array, StructArray, builder::Int64Builder};
use arrow_schema::DataType;
use novarocks_functions::aggregate_values::aggregate_extrema::{
    self as fixed, ExtremaOperation, ExtremaValue,
};
use novarocks_functions::aggregate_values::aggregate_extrema_utf8::{
    self as bytes, BytesExtremaState, SelectedBytes,
};
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use novarocks_value_arrays::ByteLayout;
use std::{alloc::Layout, cmp::Ordering, sync::Arc};

#[path = "mv_extremum_signed_kernel.rs"]
mod signed;
pub(crate) use signed::SignedExtremumDeltaKernel;

#[derive(Debug)]
pub(crate) struct MvExtremumBuildKernel {
    pub(super) contract: Arc<AggregateCallContract>,
    pub(super) domain: AggregateMaintenanceContract,
    pub(super) operation: ExtremaOperation,
}

enum Witness {
    Fixed(Option<ExtremaValue>),
    Bytes(BytesExtremaState),
}

pub(crate) struct ExtremaState {
    winner: Witness,
    multiplicity: i64,
    non_nulls: i64,
}

enum Source<'a> {
    Fixed(ExtremaValue),
    Bytes(SelectedBytes<'a>),
}

impl MvExtremumBuildKernel {
    fn input_type(&self) -> &FunctionValueType {
        self.domain
            .input()
            .expect("ordinary MIN/MAX binds a unary operand")
    }

    fn byte_layout(&self) -> Option<ByteLayout> {
        ByteLayout::from_data_type(self.domain.result().data_type())
    }

    fn read<'a>(
        &self,
        value: &'a ArrayRef,
        row: usize,
        ty: &FunctionValueType,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Source<'a>>, KernelFailure> {
        if self.byte_layout().is_some() {
            bytes::read_selected_bytes(value, row, ty.data_type(), work)
                .map(|value| value.map(Source::Bytes))
        } else {
            fixed::read(value.as_ref(), row, ty, work).map(|value| value.map(Source::Fixed))
        }
    }

    fn add_witness(
        &self,
        state: &mut ExtremaState,
        candidate: Option<Source<'_>>,
        multiplicity: i64,
        non_nulls: i64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if !(0..=non_nulls).contains(&multiplicity)
            || (multiplicity == 0) != (non_nulls == 0)
            || candidate.is_none() != (non_nulls == 0)
        {
            return Err(KernelFailure::from_domain(
                AggregateStateInconsistency::InvalidExtremaWitness,
            ));
        }
        let Some(candidate) = candidate else {
            return Ok(());
        };

        let prefer = if self.operation == ExtremaOperation::Min {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        let total = add_count(state.non_nulls, non_nulls)?;
        let count = match (&mut state.winner, candidate) {
            (Witness::Fixed(current), Source::Fixed(incoming)) => {
                let order = current
                    .map(|current| {
                        fixed::compare_extrema(
                            incoming,
                            current,
                            self.operation,
                            self.input_type().value_type().temporal(),
                            work,
                        )
                    })
                    .transpose()?;
                if order.is_none_or(|value| value == prefer) {
                    *current = Some(incoming);
                    multiplicity
                } else if order == Some(Ordering::Equal) {
                    add_count(state.multiplicity, multiplicity)?
                } else {
                    state.multiplicity
                }
            }
            (Witness::Bytes(current), Source::Bytes(incoming)) => {
                let order = current
                    .value
                    .as_deref()
                    .map(|value| bytes::compare(incoming.value, value, self.input_type(), work))
                    .transpose()?;
                if order.is_none_or(|value| value == prefer) {
                    // The original byte owner performs the actual selected
                    // copy and uses its original representation-capacity bound.
                    let fresh = BytesExtremaState { value: None };
                    let bytes = bytes::replacement(
                        &fresh,
                        Some(incoming),
                        self.operation,
                        self.input_type(),
                        work,
                    )?
                    .ok_or_else(|| {
                        internal("MV winning byte extremum did not retain its source value")
                    })?;
                    current.value = Some(bytes);
                    multiplicity
                } else if order == Some(Ordering::Equal) {
                    add_count(state.multiplicity, multiplicity)?
                } else {
                    state.multiplicity
                }
            }
            _ => {
                return Err(internal(
                    "MV extremum witness uses a different bound carrier",
                ));
            }
        };
        work.step()?;
        state.multiplicity = count;
        state.non_nulls = total;
        Ok(())
    }

    fn emit<'state, I>(
        &self,
        states: I,
        host: Option<&Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state ExtremaState>,
    {
        observed(control, |work| {
            let DataType::Struct(fields) = self.contract.final_type().data_type() else {
                return Err(internal("MV extremum state has a different output schema"));
            };
            let len = states.len();
            Layout::array::<&ExtremaState>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
            Layout::array::<i64>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
            work.flush()?;
            let mut references = Vec::new();
            references
                .try_reserve_exact(len)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            let mut counts = Int64Builder::with_capacity(len);
            let mut non_nulls = Int64Builder::with_capacity(len);
            for state in states {
                if references.len() == len {
                    return Err(internal(
                        "MV extremum state iterator exceeds its admitted length",
                    ));
                }
                counts.append_value(state.multiplicity);
                non_nulls.append_value(state.non_nulls);
                references.push(state);
                work.step()?;
            }
            if references.len() != len {
                return Err(internal(
                    "MV extremum state iterator changed its admitted length",
                ));
            }
            work.flush()?;
            let value = if self.byte_layout().is_some() {
                bytes::build(
                    self.domain.result().data_type(),
                    references.iter().map(|state| match &state.winner {
                        Witness::Bytes(bytes) => bytes,
                        _ => unreachable!("the prepared byte state admits only byte witnesses"),
                    }),
                    host,
                    control,
                )?
            } else {
                fixed::build(
                    references.iter().map(|state| match &state.winner {
                        Witness::Fixed(value) => value,
                        _ => unreachable!("the prepared fixed state admits only fixed witnesses"),
                    }),
                    self.domain.result(),
                    control,
                )?
            };
            work.flush()?;
            let result = StructArray::try_new(
                fields.clone(),
                vec![
                    value,
                    Arc::new(counts.finish()),
                    Arc::new(non_nulls.finish()),
                ],
                None,
            )
            .map_err(|_| internal("MV extremum output differs from its exact ROW"))?;
            work.flush()?;
            Ok(Arc::new(result) as ArrayRef)
        })
    }
}

impl PreparedAggregateKernel for MvExtremumBuildKernel {
    type State = ExtremaState;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }

    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        if self.byte_layout().is_some() {
            AggregateStateMemoryPolicy::BoundedRetained {
                max_retained_bytes_per_state: bytes::maximum_retained(),
            }
        } else {
            AggregateStateMemoryPolicy::FixedZero
        }
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        match &state.winner {
            Witness::Bytes(bytes) => bytes.retained_bytes(),
            Witness::Fixed(_) => 0,
        }
    }

    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(1)?;
        Ok(ExtremaState {
            winner: if self.byte_layout().is_some() {
                Witness::Bytes(BytesExtremaState { value: None })
            } else {
                Witness::Fixed(None)
            },
            multiplicity: 0,
            non_nulls: 0,
        })
    }

    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
            || input.logical_arguments().len() != 1
            || !input.order_arguments().is_empty()
        {
            return Err(invalid(
                "MV extremum update differs from its exact selected input",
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
                .ok_or_else(|| invalid("MV extremum row was not selected"))?;
            let argument = input.logical_arguments()[0];
            let candidate = self.read(
                argument.array(),
                argument.value_row(ordinal, row),
                self.input_type(),
                work,
            )?;
            let count = if candidate.is_some() { 1 } else { 0 };
            self.add_witness(state, candidate, count, count, work)
        })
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
            return Err(invalid(
                "MV extremum merge differs from its exact selected input",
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
                .ok_or_else(|| invalid("MV extremum merge row was not selected"))?;
            let value = input.state();
            let address = value.value_row(ordinal, row);
            let value = value
                .array()
                .as_any()
                .downcast_ref::<StructArray>()
                .filter(|array| {
                    address < array.len() && !array.is_null(address) && array.num_columns() == 3
                })
                .ok_or_else(|| invalid("MV extremum merge requires an actual exact ROW"))?;
            let read_count = |ordinal| {
                value
                    .column(ordinal)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .filter(|array| !array.is_null(address))
                    .map(|array| array.value(address))
                    .ok_or_else(|| {
                        invalid("MV extremum merge requires actual non-NULL count lanes")
                    })
            };
            let candidate = self.read(value.column(0), address, self.domain.result(), work)?;
            self.add_witness(state, candidate, read_count(1)?, read_count(2)?, work)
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
        self.emit(states, None, control)
    }

    fn build_final<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        self.emit(states, None, control)
    }

    fn requires_emission_context(&self) -> bool {
        matches!(
            self.domain.result().data_type(),
            DataType::Utf8View | DataType::BinaryView
        )
    }

    fn build_intermediate_evaluation_with_context<'state, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State> + Clone,
    {
        self.emit(states, context.allocator(), control)
            .map_err(Into::into)
    }

    fn build_final_evaluation_with_context<'state, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State> + Clone,
    {
        self.emit(states, context.allocator(), control)
            .map_err(Into::into)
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
            .map_err(novarocks_functions::kernel_control::compile_failure)?;
        Ok(Arc::new(Self {
            contract,
            domain: self.domain.clone(),
            operation: self.operation,
        }))
    }
}

fn add_count(old: i64, incoming: i64) -> Result<i64, KernelFailure> {
    old.checked_add(incoming)
        .ok_or_else(|| KernelFailure::from_domain(AggregateStateInconsistency::DeltaCountOverflow))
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
