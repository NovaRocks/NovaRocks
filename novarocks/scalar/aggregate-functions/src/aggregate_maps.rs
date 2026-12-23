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
//! MAP-producing folds share key identity and retain one actual key per group.
//! Partial states have the output shape. Only unordered calls can merge.
use crate::aggregate_basic_owner::{self, Fold};
use crate::aggregate_fold_window::observed;
use crate::registration::Aggregate;
use arrow_array::{Array, ArrayRef, Int64Array, ListArray, MapArray};
use arrow_schema::DataType;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator as Allocator;
use novarocks_functions::aggregate_scalar::{
    ScalarWork, TrackedAggScalarValue, tracked_scalar_from_typed_array,
};
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, KeyRelation, PureCompileControl, ValueTypeRef,
};
use novarocks_value_arrays::hash_eq::{KeyPreparationFailure, PreparedKeyOperations};
use std::sync::Arc;

mod emit;
mod state;
mod window;
use state::State;
type Scalar = TrackedAggScalarValue<Allocator>;
type Input<'a> = (&'a ArrayRef, usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Histogram,
    Union,
    Multi,
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use AggregateSemantics::*;
    for entry in [
        Aggregate::exact("histogram", 1, "(T)->map(T,bigint)")
            .meaning(Histogram)
            .display(&[("T", "map(T,bigint)")])
            .description("Count the number of times each value occurs"),
        Aggregate::exact("map_union", 1, "(map(K,V))->map(K,V)")
            .meaning(MapUnion)
            .display(&[("map(K,V)", "map(K,V)")])
            .description("Aggregate all the maps into a single map"),
        Aggregate::exact("multimap_agg", 2, "(K,V)->map(K,array(V))")
            .meaning(Multimap)
            .ordered()
            .display(&[("K, V", "map(K,array(V))")])
            .description("Aggregates all the rows (key/value pairs) into a single multimap"),
    ] {
        entry.install(
            builder,
            aggregate_basic_owner::effects(),
            PureKernelAbi::AggregateWindowV1,
            |name, d, r| {
                let op = match r.primary_semantics() {
                    Some(Histogram) => Operation::Histogram,
                    Some(MapUnion) => Operation::Union,
                    Some(Multimap) => Operation::Multi,
                    _ => unreachable!("only MAP folds register here"),
                };
                aggregate_basic_owner::build(name, d, r, op)
            },
        )?;
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct Kernel {
    contract: Arc<AggregateCallContract>,
    plan: Arc<Plan>,
}

#[derive(Debug)]
struct Plan {
    op: Operation,
    keys: PreparedKeyOperations,
    distinct_value: Option<PreparedKeyOperations>,
    ordering: Box<[(ExtremaOrder, AggregateOrderKey)]>,
}

fn identity(
    ty: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PreparedKeyOperations, KernelFailure> {
    PreparedKeyOperations::prepare_collection_key_observed(
        ty,
        KeyRelation::Identical,
        &mut |units| {
            for _ in 0..units {
                work.step().map_err(compile_failure)?;
            }
            Ok(())
        },
    )
    .map_err(|failure| match failure {
        KeyPreparationFailure::Caller(e) => e,
        KeyPreparationFailure::Unsupported(_) => invalid("invalid MAP aggregate identity key"),
    })
}

impl Fold for Operation {
    type Kernel = Kernel;
    fn arity(self) -> usize {
        if self == Self::Multi { 2 } else { 1 }
    }
    fn supports_distinct(self) -> bool {
        true
    }
    fn supports_order(self) -> bool {
        self == Self::Multi
    }
    fn prepare(
        self,
        contract: Arc<AggregateCallContract>,
        work: &mut CompileCheckpoints<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<Kernel>, KernelFailure> {
        let key = contract
            .final_type()
            .child_at(0)
            .ok_or_else(|| invalid("MAP aggregate is missing its key type"))?;
        let keys = identity(&key, work)?;
        let distinct_value = if self == Self::Multi && contract.distinct() {
            Some(identity(
                contract
                    .logical_argument_types()
                    .nth(1)
                    .ok_or_else(|| invalid("multimap_agg requires two inputs"))?,
                work,
            )?)
        } else {
            None
        };
        let ordering = contract
            .order_argument_types()
            .zip(contract.order_keys())
            .map(|(arg, key)| {
                let order = ExtremaOrder::prepare(arg.value_type(), arg.data_type(), || {
                    work.step().map_err(compile_failure)
                })?
                .ok_or_else(|| invalid("unsupported MAP aggregate order key"))?;
                Ok::<_, KernelFailure>((order, *key))
            })
            .collect::<Result<Box<[_]>, _>>()?;
        // An ordered Single call deliberately carries no merge binding.
        if contract
            .merge_state()
            .is_some_and(|state| &state.intermediate_type != contract.final_type())
            || (contract.distinct() || !ordering.is_empty())
                && contract.phase() != AggregateKernelPhase::Single
        {
            return Err(invalid("incompatible MAP aggregate state or phase"));
        }
        Ok(Arc::new(Kernel {
            contract,
            plan: Arc::new(Plan {
                op: self,
                keys,
                distinct_value,
                ordering,
            }),
        }))
    }
    fn window(
        aggregate: Arc<Kernel>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        window::prepare(aggregate, contract, control)
    }
}

fn read(
    (array, row): Input<'_>,
    ty: &ValueTypeRef,
    allocator: &Allocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<Scalar>, KernelFailure> {
    if row >= array.len() {
        return Err(internal("MAP aggregate row exceeds input length"));
    }
    tracked_scalar_from_typed_array(
        array,
        row,
        Some(ty),
        allocator,
        &mut ScalarWork::new(Some(work)),
    )
}

impl Kernel {
    fn add<'a>(
        &self,
        state: &mut State,
        first: Input<'a>,
        second: Option<Input<'a>>,
        order: impl Iterator<Item = Input<'a>>,
        frame: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        work.step()?;
        if self.plan.op == Operation::Union {
            return self.add_map(state, first, work);
        }
        let mut args = self.contract.logical_argument_types();
        let key_type = args
            .next()
            .ok_or_else(|| internal("missing MAP aggregate key"))?;
        let Some(key) = read(first, key_type.value_type(), &state.alloc, work)? else {
            return Ok(());
        };
        let index = state.locate(&self.plan, key, work)?;
        if self.plan.op == Operation::Histogram {
            return state.count(index, 1, self.contract.distinct(), work);
        }
        let v = args
            .next()
            .ok_or_else(|| internal("missing multimap value type"))?;
        let value = read(
            second.ok_or_else(|| internal("missing multimap value"))?,
            v.value_type(),
            &state.alloc,
            work,
        )?;
        state.append(
            &self.plan,
            index,
            value,
            order.zip(self.contract.order_argument_types()),
            frame,
            work,
        )
    }

    fn add_map(
        &self,
        state: &mut State,
        (array, row): Input<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        // The selected input already checked its nominal type and required
        // rows. A physical nested field may have wider nullability.
        if row >= array.len() {
            return Err(internal("invalid MAP aggregate input layout"));
        }
        if array.is_null(row) {
            return Ok(());
        }
        let map = array
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| internal("invalid MAP aggregate input"))?;
        let ty = self.contract.final_type().value_type();
        let k = ty
            .child_type_at(0)
            .ok_or_else(|| internal("missing MAP key type"))?;
        let v = ty
            .child_type_at(1)
            .ok_or_else(|| internal("missing MAP value type"))?;
        let offsets = map.value_offsets();
        for i in offsets[row] as usize..offsets[row + 1] as usize {
            work.step()?;
            let key = read((map.keys(), i), k, &state.alloc, work)?
                .ok_or_else(|| internal("NULL key in MAP aggregate input"))?;
            let index = state.locate(&self.plan, key, work)?;
            let values = map.values();
            match self.plan.op {
                Operation::Union => {
                    if !state.entries[index].seen {
                        let value = read((values, i), v, &state.alloc, work)?;
                        state.set(index, value, work)?;
                    }
                }
                Operation::Histogram => {
                    let counts = values
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| internal("invalid histogram count state"))?;
                    if counts.is_null(i) || counts.value(i) <= 0 {
                        return Err(internal("invalid histogram partial count"));
                    }
                    state.count(index, counts.value(i), false, work)?;
                }
                Operation::Multi => {
                    let lists = values
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .ok_or_else(|| internal("invalid multimap list state"))?;
                    let range = lists.value_offsets();
                    if lists.is_null(i) || range[i] >= range[i + 1] {
                        return Err(internal("empty multimap partial list"));
                    }
                    let item = v
                        .child_type_at(0)
                        .ok_or_else(|| internal("missing multimap element type"))?;
                    for j in range[i] as usize..range[i + 1] as usize {
                        work.step()?;
                        let value = read((lists.values(), j), item, &state.alloc, work)?;
                        state.append(&self.plan, index, value, std::iter::empty(), false, work)?;
                    }
                }
            }
        }
        Ok(())
    }
}

impl PreparedAggregateKernel for Kernel {
    type State = State;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn supports_local_stages(&self) -> bool {
        !self.contract.distinct() && self.contract.order_keys().is_empty()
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
            return Err(invalid("MAP local stage changed its source binding"));
        }
        Ok(Arc::new(Self {
            contract,
            plan: self.plan.clone(),
        }))
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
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
        Ok(State::new(Allocator::for_state(allocator.ok_or_else(
            || invalid("MAP state requires its host allocator"),
        )?)?))
    }
    fn prepare_update<'a>(
        &'a self,
        input: SelectedAggregateUpdateInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
            || input.logical_arguments().len() != self.plan.op.arity()
            || input.order_arguments().len() != self.plan.ordering.len()
        {
            return Err(invalid(
                "MAP aggregate update differs from its checked call",
            ));
        }
        Ok(input)
    }
    fn update_row<'a>(
        &self,
        state: &mut State,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if state.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work, _| {
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| internal("invalid MAP update ordinal"))?;
            let args = input.logical_arguments();
            let mut values = args.iter().map(|a| (a.array(), a.value_row(ordinal, row)));
            self.add(
                state,
                values.next().ok_or_else(|| internal("missing MAP input"))?,
                values.next(),
                input
                    .order_arguments()
                    .iter()
                    .map(|a| (a.array(), a.value_row(ordinal, row))),
                false,
                work,
            )
        });
        state.failed = result.is_err();
        result
    }
    fn prepare_merge<'a>(
        &'a self,
        input: SelectedAggregateMergeInput<'a, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(0)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
            || !self.supports_local_stages()
        {
            return Err(invalid("MAP merge differs from its checked call"));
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
        if state.failed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work, _| {
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| internal("invalid MAP merge ordinal"))?;
            let arg = input.state();
            self.add_map(state, (arg.array(), arg.value_row(ordinal, row)), work)
        });
        state.failed = result.is_err();
        result
    }
    fn build_intermediate<'s, I: ExactSizeIterator<Item = &'s State>>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        self.build_final(states, control)
    }
    fn build_final<'s, I: ExactSizeIterator<Item = &'s State>>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        observed(control, |work, _| self.emit(states, false, work))
    }
}
#[cfg(test)]
mod tests;
