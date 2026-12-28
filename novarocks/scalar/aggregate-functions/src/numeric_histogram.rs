// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! A histogram is exchanged as weighted binary64 centers. Its SQL MAP is
//! lossy (especially for REAL) and must never be used as a merge state.
mod buckets;
mod output;
#[cfg(test)]
mod tests;
mod window;

use crate::aggregate_basic_owner::{self, Fold};
use crate::aggregate_digest_emit;
use crate::aggregate_fold_window::observed;
use crate::registration::{self, Aggregate};
use arrow_array::{Array, ArrayRef, BinaryArray, Float32Array, Float64Array, Int64Array};
use arrow_schema::DataType;
use buckets::Histogram;
use hashbrown::{HashSet, hash_map::DefaultHashBuilder};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator as Allocator;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::position_order::scratch;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl, ValueKind};
use std::sync::Arc;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use DataType::{Float32, Float64, Int64};
    static REAL: [DataType; 3] = [Int64, Float32, Float64];
    static DOUBLE: [DataType; 3] = [Int64, Float64, Float64];
    let mut entries = Vec::new();
    for (inputs, signature, display) in [
        (
            &REAL[..2],
            "(bigint,real)->map(real,real)",
            &[("bigint, real", "map(real, real)")],
        ),
        (
            &REAL[..],
            "(bigint,real,double)->map(real,real)",
            &[("bigint, real, double", "map(real, real)")],
        ),
        (
            &DOUBLE[..2],
            "(bigint,double)->map(double,double)",
            &[("bigint, double", "map(double, double)")],
        ),
        (
            &DOUBLE[..],
            "(bigint,double,double)->map(double,double)",
            &[("bigint, double, double", "map(double, double)")],
        ),
    ] {
        entries.push(
            Aggregate::exact("numeric_histogram", inputs.len(), signature)
                .meaning(AggregateSemantics::NumericHistogram)
                .physical(inputs)
                .display(display)
                .required_state()
                .state("numeric-histogram-f64-v1")
                .installed(
                    aggregate_basic_owner::effects(),
                    PureKernelAbi::AggregateWindowV1,
                )?,
        );
    }
    registration::install(builder, entries, |name, declaration, resolver| {
        aggregate_basic_owner::build(name, declaration, resolver, Operation)
    })
}

#[derive(Clone, Copy)]
struct Operation;

#[derive(Debug)]
struct Kernel {
    contract: Arc<AggregateCallContract>,
    real: bool,
}

type Keys = HashSet<[u64; 3], DefaultHashBuilder, Allocator>;

struct State {
    owner: Arc<dyn AggregateStateAllocator>,
    value: Option<Histogram>,
    keys: Option<Keys>,
}

impl Fold for Operation {
    type Kernel = Kernel;
    fn arity(self) -> usize {
        2
    }
    fn accepts_arity(self, arity: usize) -> bool {
        matches!(arity, 2 | 3)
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
        let arity = contract.call().logical_argument_count();
        let args = contract.logical_argument_types();
        let output = contract.final_type();
        let distinct = contract
            .state_interpretation()
            .map_or(contract.distinct(), |original| original.distinct);
        if !self.accepts_arity(arity)
            || args.len() != arity
            || !contract.order_keys().is_empty()
            || (distinct && contract.phase() != AggregateKernelPhase::Single)
            || !output.nullable()
            || contract.merge_state().is_some_and(|binding| {
                let ty = &binding.intermediate_type;
                ty.value_type().kind() != &ValueKind::Binary
                    || ty.data_type() != &DataType::Binary
                    || ty.nullable()
            })
        {
            return Err(invalid("numeric_histogram stage metadata is incompatible"));
        }
        let width = contract
            .logical_argument_types()
            .nth(1)
            .ok_or_else(|| invalid("numeric_histogram requires a value"))?
            .data_type();
        let DataType::Map(entries, false) = output.data_type() else {
            return Err(invalid("numeric_histogram requires MAP output"));
        };
        let valid_entries = matches!(entries.data_type(),DataType::Struct(fields)
            if fields.len()==2 && fields[0].data_type()==width
                && fields[1].data_type()==width && !fields[0].is_nullable()
                && fields[1].is_nullable());
        let valid_inputs=args.zip([&DataType::Int64,width,&DataType::Float64]).all(|(arg,expected)| {
            arg.data_type()==expected && matches!(arg.value_type().kind(),ValueKind::Scalar(actual) if actual==expected)
        });
        if !matches!(width, DataType::Float32 | DataType::Float64)
            || !valid_entries
            || !valid_inputs
        {
            return Err(invalid(
                "numeric_histogram carrier differs from the selected overload",
            ));
        }
        let real = width == &DataType::Float32;
        Ok(Arc::new(Kernel { contract, real }))
    }
    fn window(
        aggregate: Arc<Self::Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        crate::aggregate_window_adapter::tracked::prepare_fold(aggregate, contract, control)
    }
}

fn read<T: Array + 'static>(array: &ArrayRef) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| invalid("numeric_histogram input differs from its selected carrier"))
}

fn sql_bits(value: f64) -> u64 {
    if value == 0.0 {
        0
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

impl State {
    fn admit(
        &mut self,
        limit: i64,
        value: f64,
        weight: f64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        let key = [limit as u64, sql_bits(value), sql_bits(weight)];
        let keys = match &mut self.keys {
            Some(keys) => keys,
            slot => slot.insert(Keys::with_hasher_in(
                DefaultHashBuilder::default(),
                Allocator::try_new(Arc::clone(&self.owner))?,
            )),
        };
        if keys.contains(&key) {
            return Ok(false);
        }
        if keys.len() == keys.capacity() {
            control.checkpoint(0)?;
            keys.try_reserve(1)
                .map_err(|_| keys.allocator().take_failure())?;
            control.checkpoint(0)?;
        }
        Ok(keys.insert(key))
    }
}

impl Kernel {
    fn state_tag(&self) -> u8 {
        // v1 reserves a disjoint tag per logical signature.
        48 + 2 * u8::from(self.real) + u8::from(self.contract.call().logical_argument_count() == 3)
    }

    fn contribution<'a>(
        &self,
        mut inputs: impl Iterator<Item = (&'a ArrayRef, usize)>,
    ) -> Result<Option<(i64, f64, f64)>, KernelFailure> {
        let (Some((limits, i)), Some((values, j))) = (inputs.next(), inputs.next()) else {
            return Err(invalid("numeric_histogram input is missing"));
        };
        if limits.is_null(i) || values.is_null(j) {
            return Ok(None);
        }
        let weight = match inputs.next() {
            Some((weights, k)) if weights.is_null(k) => return Ok(None),
            Some((weights, k)) => read::<Float64Array>(weights)?.value(k),
            None => 1.0,
        };
        let limit = read::<Int64Array>(limits)?.value(i);
        let value = if self.real {
            f64::from(read::<Float32Array>(values)?.value(j))
        } else {
            read::<Float64Array>(values)?.value(j)
        };
        Ok(Some((limit, value, weight)))
    }

    fn add<'a>(
        &self,
        state: &mut State,
        logical: impl Iterator<Item = (&'a ArrayRef, usize)>,
        distinct: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let Some((limit, value, weight)) = self.contribution(logical)? else {
            return Ok(());
        };
        if distinct && !state.admit(limit, value, weight, control)? {
            return Ok(());
        }
        let histogram = match &mut state.value {
            Some(histogram) => histogram,
            slot => slot.insert(Histogram::new(
                limit,
                &Allocator::try_new(Arc::clone(&state.owner))?,
            )?),
        };
        histogram.add(value, weight, control)
    }

    fn combine(
        &self,
        state: &mut State,
        input: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        match input {
            [tag, 0] if *tag == self.state_tag() => Ok(()),
            [tag, 1, bytes @ ..] if *tag == self.state_tag() => {
                let allocator = Allocator::try_new(Arc::clone(&state.owner))?;
                Histogram::merge(&mut state.value, bytes, &allocator, control)
            }
            _ => Err(internal(
                "numeric_histogram phase state has a foreign envelope",
            )),
        }
    }

    fn build<'a>(
        &self,
        states: impl ExactSizeIterator<Item = &'a State>,
        host: &Arc<dyn AggregateStateAllocator>,
        intermediate: bool,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        observed(control, |work, control| {
            let allocator = Allocator::try_new(Arc::clone(host))?;
            if intermediate {
                let mut payloads = scratch(states.len(), &allocator)?;
                for state in states {
                    work.step()?;
                    payloads.push(
                        state
                            .value
                            .as_ref()
                            .map(|h| h.serialize(control))
                            .transpose()?,
                    );
                }
                aggregate_digest_emit::emit(payloads.iter(), host, Some(self.state_tag()), work)
            } else {
                let mut frames = scratch(states.len(), &allocator)?;
                for state in states {
                    work.step()?;
                    frames.push(
                        state
                            .value
                            .as_ref()
                            .map(|h| h.snapshot(control))
                            .transpose()?,
                    );
                }
                output::emit(
                    frames.iter(),
                    self.contract.final_type().data_type(),
                    host,
                    work,
                )
            }
        })
    }
}
impl PreparedAggregateKernel for Kernel {
    type State = State;
    type PreparedUpdateBatch<'batch> = SelectedAggregateUpdateInput<'batch, 'batch>;
    type PreparedMergeBatch<'batch> = SelectedAggregateMergeInput<'batch, 'batch>;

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
                "numeric_histogram local stage changed its source binding",
            ));
        }
        Ok(Arc::new(Self {
            contract,
            real: self.real,
        }))
    }

    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }

    fn requires_helper_memory(&self) -> bool {
        true
    }

    fn requires_emission_context(&self) -> bool {
        true
    }

    fn create_state(&self, _: &dyn KernelEvaluationControl) -> Result<Self::State, KernelFailure> {
        Err(invalid(
            "numeric_histogram state requires its original allocation host",
        ))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        let owner = allocator
            .ok_or_else(|| invalid("numeric_histogram state lacks its allocation host"))?;
        Ok(State {
            owner,
            value: None,
            keys: None,
        })
    }

    fn prepare_update<'batch>(
        &'batch self,
        input: SelectedAggregateUpdateInput<'batch, 'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'batch>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid(
                "numeric_histogram update differs from its checked call",
            ));
        }
        Ok(input)
    }

    fn update_row<'batch>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("numeric_histogram update row is outside its selection"))?;
        let logical = input
            .logical_arguments()
            .iter()
            .map(|a| (a.array(), a.value_row(ordinal, row)));
        self.add(state, logical, self.contract.distinct(), control)
    }

    fn prepare_merge<'batch>(
        &'batch self,
        input: SelectedAggregateMergeInput<'batch, 'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'batch>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid(
                "numeric_histogram merge differs from its checked call",
            ));
        }
        Ok(input)
    }

    fn merge_row<'batch>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let selection_row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("numeric_histogram merge row is outside its selection"))?;
        let source = input.state();
        let row = source.value_row(ordinal, selection_row);
        let values = read::<BinaryArray>(source.array())?;
        if row >= values.len() || values.is_null(row) {
            return Err(internal("numeric_histogram phase state is missing"));
        }
        self.combine(state, values.value(row), control)
    }

    fn build_intermediate<'state, I>(
        &self,
        _: I,
        _: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        Err(invalid(
            "numeric_histogram requires its original emission host",
        ))
    }

    fn build_final<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        self.build_intermediate(states, control)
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
        let host = context
            .allocator()
            .ok_or_else(|| invalid("numeric_histogram output lacks its allocation host"))?;
        self.build(states, host, true, control).map_err(Into::into)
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
        let host = context
            .allocator()
            .ok_or_else(|| invalid("numeric_histogram output lacks its allocation host"))?;
        self.build(states, host, false, control).map_err(Into::into)
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state.value.as_ref().map_or(0, Histogram::retained_bytes)
            + state.keys.as_ref().map_or(0, |keys| {
                keys.allocator().metadata_bytes() + keys.raw_table().allocation_info().1.size()
            })
    }
}
