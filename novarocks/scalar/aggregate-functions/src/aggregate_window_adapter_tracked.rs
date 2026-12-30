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
//! Owned, checked window partitions for variable-width aggregate results.

use crate::aggregate_array::ArrayKernel;
use crate::aggregate_concat::ListaggKernel;
use crate::aggregate_concat_core::listagg_emission;
use crate::aggregate_extrema_dispatch::PreparedExtrema;
use crate::{aggregate_array::is_scalar_json, aggregate_array_core::PreparedAggregateJsonKey};
use allocator_api2::vec::Vec as HostVec;
use arrow_array::{Array, ArrayRef, LargeBinaryArray, StringArray};
use arrow_buffer::{Buffer, NullBufferBuilder, OffsetBuffer};
use arrow_schema::DataType;
use hashbrown::{HashMap, hash_map::DefaultHashBuilder, raw::RawTable};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarStateAllocator;
use novarocks_functions::aggregate_scalar::ScalarWork;
use novarocks_functions::control_values::{
    assemble_indexed_values_in, indexed_value_offset_count, normalize_indexed_value_in,
    visit_indexed_value_offsets, window_i32_offset_failure,
};
use novarocks_functions::kernel_control::{
    KernelControlObservation, compile_failure, internal, invalid,
};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use novarocks_functions::position_order::{
    append_segment, is_orderable_type, scratch, stable_positions,
};
use novarocks_functions::scalar_output_operation::with_scalar_output_peak;
use novarocks_functions::selected_copy::{checked_utf8_output_offset, list_from_segments_in};
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, KeyComparison, KeyRelation, PureCompileControl,
};
use novarocks_value_arrays::ValueFailure;
use novarocks_value_arrays::hash_eq::{
    BoundKeyArray, KeyPreparationFailure, KeyRows, PreparedKeyOperations,
};
use novarocks_value_arrays::ordered::{Order, OrderedArray, PreparedOrder};
use std::{cmp::Ordering, hash::Hasher, sync::Arc};

fn observed<T>(
    control: &dyn KernelEvaluationControl,
    body: impl FnOnce(
        &mut EvaluationCheckpoints<'_>,
        &dyn KernelEvaluationControl,
    ) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let observation = KernelControlObservation::new(control);
    observation.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(&observation);
    let result = body(&mut work, &observation);
    observation.finish(work.finish_result(result))
}

#[derive(Debug)]
pub(crate) enum TrackedWindowOwner {
    Array(Arc<ArrayKernel>),
    Listagg(Arc<ListaggKernel>),
    Utf8Extrema(Arc<PreparedExtrema>),
}

impl TrackedWindowOwner {
    fn aggregate(&self) -> &Arc<AggregateCallContract> {
        match self {
            Self::Array(kernel) => kernel.contract(),
            Self::Listagg(kernel) => kernel.contract(),
            Self::Utf8Extrema(kernel) => kernel.contract(),
        }
    }

    pub(crate) fn prepare(
        self,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        self.prepare_tracked(contract, control)
    }
}

trait Strategy: std::fmt::Debug + Send + Sync + Sized + 'static {
    fn stream(
        prepared: Arc<PreparedTrackedWindow<Self>>,
        class: WindowClass,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure>;

    fn finalization(&self) -> novarocks_functions::WindowFinalization {
        novarocks_functions::WindowFinalization::Reusable
    }

    fn access(&self) -> novarocks_functions::WindowAccess {
        novarocks_functions::WindowAccess::Partition
    }

    type Saved: Send;
    type Prefix: Send;
    fn prefix_bytes(&self, _: &Self::Prefix) -> usize {
        0
    }

    fn contract(&self) -> &Arc<AggregateCallContract>;
    fn ignores_repetitions(&self) -> bool {
        false
    }
    fn array(&self) -> bool {
        false
    }
    fn check(
        partition: &mut TrackedWindowPartition<Self>,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure>;
    fn emit(
        partition: &mut TrackedWindowPartition<Self>,
        selection: Selection<'_>,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>;
    fn prepare_tracked(
        self,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result = (|| {
            let aggregate = self.contract();
            work.step().map_err(compile_failure)?;
            if !contract
                .aggregate()
                .is_some_and(|original| Arc::ptr_eq(original, aggregate))
                || aggregate.phase() != AggregateKernelPhase::Single
                || aggregate.state_input_type().is_some()
                || contract.options().ignore_nulls()
            {
                return Err(invalid("tracked OVER requires its exact Single aggregate"));
            }
            let json_distinct = aggregate.distinct()
                && self.array()
                && aggregate.order_keys().is_empty()
                && aggregate.logical_argument_types().len() == 1
                && aggregate
                    .logical_argument_types()
                    .next()
                    .is_some_and(is_scalar_json);
            let keys = if aggregate.distinct() && !json_distinct && !self.ignores_repetitions() {
                aggregate
                    .logical_argument_types()
                    .chain(aggregate.order_argument_types())
                    .map(|argument| {
                        PreparedKeyOperations::prepare_collection_key_observed(
                            argument,
                            KeyRelation::Identical,
                            &mut |units| observe_compile(units, &mut work),
                        )
                        .map_err(|error| match error {
                            KeyPreparationFailure::Caller(error) => error,
                            KeyPreparationFailure::Unsupported(_) => {
                                invalid("window DISTINCT has no exact key recipe")
                            }
                        })
                    })
                    .collect::<Result<Box<[_]>, _>>()?
            } else {
                Box::default()
            };
            let ordering = prepare_order(aggregate, &mut work)?;
            let offsets = indexed_value_offset_count(contract.result_type().data_type())?;
            Ok(Arc::new(PreparedTrackedWindow {
                owner: self,
                contract,
                keys,
                json_distinct,
                ordering,
                offsets,
            }) as Arc<dyn PreparedWindowKernel>)
        })();
        work.finish_result(result, compile_failure)
    }
}

fn observe_compile(units: usize, work: &mut CompileCheckpoints<'_>) -> Result<(), KernelFailure> {
    for _ in 0..units {
        work.step().map_err(compile_failure)?;
    }
    Ok(())
}

pub(crate) fn admit_frame_modifiers(
    selected: &FunctionBindingSelection,
    logical_count: usize,
    distinct: bool,
    ordered: bool,
    control: &dyn PureCompileControl,
) -> Result<(), FunctionBindingError> {
    admit_known_frame_modifiers(
        selected,
        logical_count,
        distinct,
        ordered,
        false,
        &|_| false,
        control,
    )
}

pub(crate) fn admit_known_frame_modifiers(
    selected: &FunctionBindingSelection,
    logical_count: usize,
    distinct: bool,
    ordered: bool,
    allow_json_payload: bool,
    is_unresolved: &dyn Fn(usize) -> bool,
    control: &dyn PureCompileControl,
) -> Result<(), FunctionBindingError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    if selected.argument_types.len() < logical_count
        || ordered != (selected.argument_types.len() > logical_count)
    {
        return Err(FunctionBindingError::InvalidBinding(
            "aggregate window requires its exact logical and ORDER BY channels".into(),
        ));
    }
    let unavailable = || FunctionBindingError::UnavailableImplementation(selected.overload.clone());
    for (ordinal, argument) in selected.argument_types.iter().enumerate() {
        work.step()?;
        let FunctionArgumentType::Value(argument) = argument else {
            return Err(FunctionBindingError::InvalidBinding(
                "aggregate window requires exact Value channels".into(),
            ));
        };
        if is_unresolved(ordinal) {
            continue;
        }
        if ordinal >= logical_count {
            if !is_orderable_type(argument.value_type(), &mut || work.step())? {
                return Err(FunctionBindingError::InvalidBinding(
                    "aggregate function ORDER BY expression must be orderable".into(),
                ));
            }
        } else if distinct {
            let observe = |units: usize| {
                for _ in 0..units {
                    work.step()?;
                }
                Ok::<(), novarocks_scalar_types::CompileControlError>(())
            };
            let relation = KeyRelation::Identical;
            let supported = if allow_json_payload {
                relation
                    .validate_type_with_json_observed(argument.value_type(), observe)?
                    .is_ok()
            } else {
                relation
                    .validate_type_observed(argument.value_type(), observe)?
                    .is_ok()
            };
            if !supported {
                return Err(unavailable());
            }
        }
    }
    work.finish()?;
    Ok(())
}

#[derive(Debug)]
struct PreparedTrackedWindow<S> {
    owner: S,
    contract: Arc<WindowCallContract>,
    keys: Box<[PreparedKeyOperations]>,
    json_distinct: bool,
    ordering: Box<[(PreparedOrder, Order)]>,
    offsets: usize,
}

pub(crate) struct WindowChannel {
    array: ArrayRef,
    broadcast: Option<usize>,
}
impl WindowChannel {
    fn new(source: EvaluatedArgument<'_>) -> Self {
        let broadcast = match source {
            EvaluatedArgument::Column(_) | EvaluatedArgument::SelectedColumn(_) => None,
            _ => Some(source.value_row(0, 0)),
        };
        Self {
            array: Arc::clone(source.array()),
            broadcast,
        }
    }
    pub(crate) fn input(&self, row: usize) -> (&ArrayRef, usize) {
        (&self.array, self.row(row))
    }
    fn row(&self, row: usize) -> usize {
        self.broadcast.unwrap_or(row)
    }
}
type WindowVec<T> = HostVec<T, HostAggregateAllocator>;

struct TrackedWindowPartition<S: Strategy> {
    saved: WindowVec<S::Saved>,
    saved_bytes: usize,
    prepared: Arc<PreparedTrackedWindow<S>>,
    frames: WindowVec<WindowFrameRows>,
    logical: WindowVec<WindowChannel>,
    order: WindowVec<WindowChannel>,
    geometry: WindowVec<usize>,
    checked: WindowVec<Option<usize>>,
    emission: FrameScratch,
    prefix: Option<S::Prefix>,
    json_keys: Option<WindowJsonKeys>,
    host: Arc<dyn AggregateStateAllocator>,
    allocator: HostAggregateAllocator,
    body: OpaqueReservation,
    closed: bool,
}

impl<S: Strategy> PreparedWindowKernel for PreparedTrackedWindow<S> {
    fn start_stream(
        self: Arc<Self>,
        _: WindowInvocationContext,
        class: WindowClass,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        S::stream(self, class, host, control)
    }

    fn access(&self) -> novarocks_functions::WindowAccess {
        self.owner.access()
    }

    fn finalization(&self) -> novarocks_functions::WindowFinalization {
        self.owner.finalization()
    }

    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }

    fn partition_retention(&self, _: usize) -> Result<WindowPartitionRetention, KernelFailure> {
        Ok(WindowPartitionRetention::AllocationTracked)
    }

    fn partition_retained_upper_bound(&self, _: usize) -> Result<usize, KernelFailure> {
        Err(invalid(
            "tracked window requires its original host allocator",
        ))
    }

    fn supports_owned_partition(&self) -> bool {
        true
    }

    fn begin_partition<'input>(
        self: Arc<Self>,
        _: WindowPartitionInput<'input>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'input>, KernelFailure> {
        control.checkpoint(0)?;
        Err(invalid(
            "tracked window requires its original host allocator",
        ))
    }

    fn begin_owned_partition_evaluated(
        self: Arc<Self>,
        input: WindowPartitionInput<'_>,
        _: WindowInvocationContext,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition>, WindowEvaluationFailure> {
        Ok(self.prepare_partition(input, host, control)?)
    }

    fn begin_partition_evaluated<'input>(
        self: Arc<Self>,
        input: WindowPartitionInput<'input>,
        _: WindowInvocationContext,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'input>, WindowEvaluationFailure> {
        let host = allocator
            .ok_or_else(|| invalid("tracked window requires its original host allocator"))?;
        Ok(self.prepare_partition(input, host, control)?)
    }
}

impl<S: Strategy> PreparedTrackedWindow<S> {
    fn needs_deduplication(&self) -> bool {
        !self.keys.is_empty() || self.json_distinct
    }

    fn prepare_partition(
        self: Arc<Self>,
        input: WindowPartitionInput<'_>,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition>, KernelFailure> {
        observed(control, |work, control| {
            let full = input.full_input();
            if !std::ptr::eq(full.contract(), self.contract.as_ref()) {
                return Err(invalid("tracked partition has a foreign window contract"));
            }
            work.flush()?;
            let allocator = HostAggregateAllocator::try_new_with_journal(Arc::clone(&host))?;
            let charge = OpaqueRetainedCharge::try_new(Arc::clone(&host))?;
            let body = charge.reserve_operation(size_of::<TrackedWindowPartition<S>>())?;
            let rows = full.partition_rows();
            let mut logical = scratch(full.logical_arguments().len(), &allocator)?;
            let mut order = scratch(full.order_arguments().len(), &allocator)?;
            for argument in full.logical_arguments() {
                logical.push(WindowChannel::new(*argument));
                work.step()?;
            }
            for argument in full.order_arguments() {
                order.push(WindowChannel::new(*argument));
                work.step()?;
            }
            if self.owner.array()
                && let DataType::List(item) = self.contract.result_type().data_type()
            {
                logical[0].array = normalize_indexed_value_in(
                    &logical[0].array,
                    item.data_type(),
                    Arc::clone(&host),
                    control,
                )?;
            }
            let mut frames = scratch(rows, &allocator)?;
            for frame in input.retained_frames() {
                frames.push(frame);
                work.step()?;
            }
            let count = rows
                .checked_mul(self.offsets)
                .ok_or(KernelFailure::ResourceExhausted)?;
            let checked = scratch(if self.owner.array() { 0 } else { rows }, &allocator)?;
            let emission = FrameScratch::new(&allocator)?;
            let json_keys = self.json_distinct.then(|| WindowJsonKeys::new(&allocator));
            let mut result = TrackedWindowPartition {
                saved: scratch(0, &allocator)?,
                saved_bytes: 0,
                prepared: self,
                frames,
                logical,
                order,
                geometry: scratch(count, &allocator)?,
                checked,
                emission,
                prefix: None,
                json_keys,
                host,
                allocator,
                body,
                closed: false,
            };
            S::check(&mut result, work, control)?;
            work.flush()?;
            Ok(Box::new(result) as Box<dyn WindowKernelPartition>)
        })
    }
}

#[derive(Clone, Copy)]
struct KeyEntry {
    hash: u64,
    row: usize,
}

struct FrameScratch {
    rows: WindowVec<usize>,
    temporary: WindowVec<usize>,
    index: RawTable<KeyEntry, HostAggregateAllocator>,
    last: Option<WindowFrameRows>,
}

/// One installed JSON channel uses actual source coordinates so broadcast
/// inputs and candidates shared by overlapping frames reuse their key.
struct WindowJsonKeys {
    keys: HashMap<usize, PreparedAggregateJsonKey, DefaultHashBuilder, HostAggregateAllocator>,
    backing_bytes: usize,
}

impl WindowJsonKeys {
    fn new(allocator: &HostAggregateAllocator) -> Self {
        Self {
            keys: HashMap::with_hasher_in(DefaultHashBuilder::default(), allocator.clone()),
            backing_bytes: 0,
        }
    }

    fn array(source: &WindowChannel) -> Result<&LargeBinaryArray, KernelFailure> {
        source
            .array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| internal("ARRAY_AGG DISTINCT window JSON channel is not LargeBinary"))
    }

    fn prepare(
        &mut self,
        source: &WindowChannel,
        row: usize,
        allocator: &HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<u64, KernelFailure> {
        self.prepare_value(Self::array(source)?, row, row, allocator, work)
    }

    fn prepare_value(
        &mut self,
        array: &LargeBinaryArray,
        index: usize,
        row: usize,
        allocator: &HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<u64, KernelFailure> {
        if array.is_null(index) {
            // A collision with the SQL NULL bucket still checks nullness.
            return Ok(0);
        }
        if let Some(key) = self.keys.get(&row) {
            return Ok(key.hash);
        }
        work.flush()?;
        let key = PreparedAggregateJsonKey::prepare(array.value(index), allocator, work.control())?;
        let hash = key.hash;
        allocator.try_reserve_operation("reserve ARRAY_AGG DISTINCT window JSON key", || {
            self.keys.try_reserve(1)
        })?;
        self.backing_bytes = self
            .backing_bytes
            .checked_add(key.retained_bytes())
            .ok_or(KernelFailure::ResourceExhausted)?;
        self.keys.insert(row, key);
        Ok(hash)
    }

    fn same(
        &self,
        source: &WindowChannel,
        left: usize,
        right: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let array = Self::array(source)?;
        let left_null = array.is_null(left);
        let right_null = array.is_null(right);
        if left_null || right_null {
            return Ok(left_null && right_null);
        }
        let (Some(left), Some(right)) = (self.keys.get(&left), self.keys.get(&right)) else {
            return Err(internal(
                "ARRAY_AGG DISTINCT window JSON key was not prepared",
            ));
        };
        work.flush()?;
        left.equals(right, work.control())
    }

    fn retained_bytes(&self) -> usize {
        self.keys.raw_table().allocation_info().1.size() + self.backing_bytes
    }
}

impl FrameScratch {
    fn can_reuse(&self, frame: WindowFrameRows) -> bool {
        !frame.has_exclusion() && self.last == Some(frame)
    }

    fn new(allocator: &HostAggregateAllocator) -> Result<Self, KernelFailure> {
        Ok(Self {
            rows: scratch(0, allocator)?,
            temporary: scratch(0, allocator)?,
            index: RawTable::new_in(allocator.clone()),
            last: None,
        })
    }
    fn retained_bytes(&self) -> usize {
        (self.rows.capacity() + self.temporary.capacity()) * size_of::<usize>()
            + self.index.allocation_info().1.size()
    }
}
const KEY_HASH: novarocks_value_arrays::hash_eq::ByteHashAlgorithm =
    novarocks_value_arrays::hash_eq::ByteHashAlgorithm::Fnv1a64 {
        seed: 0xcbf2_9ce4_8422_2325,
    };
struct FrameRows<'a> {
    logical: &'a [WindowChannel],
    order: &'a [WindowChannel],
    keys: &'a [PreparedKeyOperations],
    bound_keys: WindowVec<BoundKeyArray<'a>>,
    ordering: WindowVec<OrderedChannel<'a>>,
    state: &'a mut FrameScratch,
    allocator: &'a HostAggregateAllocator,
    json_keys: Option<&'a mut WindowJsonKeys>,
}

impl<'a> FrameRows<'a> {
    fn new<S: Strategy>(
        prepared: &'a PreparedTrackedWindow<S>,
        logical: &'a [WindowChannel],
        order: &'a [WindowChannel],
        allocator: &'a HostAggregateAllocator,
        state: &'a mut FrameScratch,
        json_keys: Option<&'a mut WindowJsonKeys>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        let keys = &prepared.keys;
        let mut bound_keys = scratch(keys.len(), allocator)?;
        for (key, source) in keys.iter().zip(logical.iter().chain(order)) {
            let bound = key
                .bind_observed(&source.array, KeyRows::All, &mut |units| {
                    observe_eval(units, work)
                })
                .map_err(key_failure)?;
            bound_keys.push(bound);
        }
        Ok(Self {
            logical,
            order,
            keys,
            bound_keys,
            ordering: bind_order(&prepared.ordering, order, allocator, work)?,
            state,
            allocator,
            json_keys,
        })
    }

    fn fill(
        &mut self,
        frame: WindowFrameRows,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<usize, KernelFailure> {
        work.step()?;
        if self.state.can_reuse(frame) {
            return Ok(self.state.rows.len());
        }
        let append =
            super::append_from(self.state.last, frame).filter(|_| self.ordering.is_empty());
        let start = if let Some(end) = append {
            end
        } else {
            self.state.rows.clear();
            self.state.index.clear();
            frame.raw().start
        };
        let prefix = self.state.rows.len();
        for row in frame
            .segments()
            .flat_map(|segment| segment.start.max(start)..segment.end)
        {
            work.step()?;
            if (!self.keys.is_empty() || self.json_keys.is_some()) && !self.insert_key(row, work)? {
                continue;
            }
            if self.state.rows.len() == self.state.rows.capacity() {
                work.flush()?;
                self.state
                    .rows
                    .try_reserve(1)
                    .map_err(|_| self.allocator.take_failure())?;
            }
            self.state.rows.push(row);
        }
        self.state.last = Some(frame);
        if !self.ordering.is_empty() {
            work.flush()?;
            self.state.temporary.clear();
            self.state
                .temporary
                .try_reserve(self.state.rows.len())
                .map_err(|_| self.allocator.take_failure())?;
            self.state.temporary.resize(self.state.rows.len(), 0);
            let ordering = &self.ordering;
            stable_positions(
                &mut self.state.rows,
                &mut self.state.temporary,
                work,
                |left, right, work| compare_order(ordering, left, right, work),
            )?;
            work.flush()?;
        }
        Ok(prefix)
    }

    fn insert_key(
        &mut self,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let hash = if let Some(keys) = self.json_keys.as_deref_mut() {
            let source = &self.logical[0];
            keys.prepare(source, source.row(row), self.allocator, work)?
        } else {
            let mut hash = std::hash::DefaultHasher::new();
            for ((recipe, values), source) in self
                .keys
                .iter()
                .zip(&self.bound_keys)
                .zip(self.logical.iter().chain(self.order))
            {
                hash.write_u64(
                    recipe
                        .hash_collection_key(
                            values,
                            source.row(row),
                            Some(
                                &mut novarocks_functions::json_canonical::JsonPreparedKeys::new(
                                    self.allocator,
                                    work.control(),
                                ),
                            ),
                            &mut |units| observe_eval(units, work),
                            &mut |v, w| {
                                novarocks_functions::variant_value::relation::hash_in(
                                    v,
                                    KEY_HASH,
                                    self.allocator,
                                    w,
                                )
                            },
                        )
                        .map_err(key_failure)?
                        .hash,
                );
            }
            hash.finish()
        };
        let mut failure = None;
        let existing = self
            .state
            .index
            .get(hash, |entry| {
                if entry.hash != hash || failure.is_some() {
                    return false;
                }
                match self.same_key(row, entry.row, work) {
                    Ok(same) => same,
                    Err(error) => {
                        failure = Some(error);
                        false
                    }
                }
            })
            .is_some();
        if let Some(error) = failure {
            return Err(error);
        }
        if existing {
            return Ok(false);
        }
        if self.state.index.len() == self.state.index.capacity() {
            work.flush()?;
            self.state
                .index
                .try_reserve(1, |entry| entry.hash)
                .map_err(|_| self.allocator.take_failure())?;
        }
        self.state
            .index
            .insert(hash, KeyEntry { hash, row }, |entry| entry.hash);
        Ok(true)
    }

    fn same_key(
        &self,
        left: usize,
        right: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        if let Some(keys) = self.json_keys.as_deref() {
            let source = &self.logical[0];
            return keys.same(source, source.row(left), source.row(right), work);
        }
        for ((recipe, values), source) in self
            .keys
            .iter()
            .zip(&self.bound_keys)
            .zip(self.logical.iter().chain(self.order))
        {
            let comparison = recipe
                .compare_collection_keys(
                    values,
                    values,
                    (source.row(left), source.row(right)),
                    self.allocator,
                    Some(
                        &mut novarocks_functions::json_canonical::JsonPreparedKeys::new(
                            self.allocator,
                            work.control(),
                        ),
                    ),
                    &mut |units| observe_eval(units, work),
                    &mut |a, b, w| {
                        novarocks_functions::variant_value::relation::equal_in(
                            a,
                            b,
                            self.allocator,
                            w,
                        )
                    },
                    &mut |v, w| {
                        novarocks_functions::variant_value::relation::hash_in(
                            v,
                            KEY_HASH,
                            self.allocator,
                            w,
                        )
                    },
                )
                .map_err(key_failure)?;
            match comparison {
                KeyComparison::True => {}
                KeyComparison::False => return Ok(false),
                _ => return Err(internal("IDENTICAL aggregate window key was indeterminate")),
            }
        }
        Ok(true)
    }
}

fn observe_eval(units: usize, work: &mut EvaluationCheckpoints<'_>) -> Result<(), KernelFailure> {
    for _ in 0..units {
        work.step()?;
    }
    Ok(())
}

fn key_failure(failure: ValueFailure<KernelFailure>) -> KernelFailure {
    match failure {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => KernelFailure::from_domain(error),
    }
}

fn prepare_order(
    contract: &AggregateCallContract,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Box<[(PreparedOrder, Order)]>, KernelFailure> {
    contract
        .order_argument_types()
        .zip(contract.order_keys())
        .map(|(argument, key)| {
            let prepared = PreparedOrder::new(argument, &mut |n| observe_compile(n, work))
                .map_err(key_failure)?;
            Ok((
                prepared,
                Order {
                    descending: !key.ascending,
                    nulls_first: key.nulls_first,
                },
            ))
        })
        .collect()
}

/// A literal or parameter has one physical position for every frame row.
struct OrderedChannel<'a> {
    values: OrderedArray<'a>,
    order: Order,
    broadcast: Option<usize>,
}

fn bind_order<'a>(
    ordering: &'a [(PreparedOrder, Order)],
    channels: &'a [WindowChannel],
    allocator: &HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<WindowVec<OrderedChannel<'a>>, KernelFailure> {
    let mut bound = scratch(channels.len(), allocator)?;
    for ((prepared, order), channel) in ordering.iter().zip(channels) {
        let values = prepared
            .bind(&channel.array, KeyRows::All, &mut |n| work.advance(n))
            .map_err(key_failure)?;
        bound.push(OrderedChannel {
            values,
            order: *order,
            broadcast: channel.broadcast,
        });
    }
    Ok(bound)
}

fn compare_order(
    ordering: &[OrderedChannel<'_>],
    left: usize,
    right: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Ordering, KernelFailure> {
    for channel in ordering {
        work.step()?;
        let compared = channel
            .values
            .compare(
                channel.broadcast.unwrap_or(left),
                &channel.values,
                channel.broadcast.unwrap_or(right),
                channel.order,
                &mut |n| work.advance(n),
            )
            .map_err(key_failure)?;
        if compared != Ordering::Equal {
            return Ok(compared);
        }
    }
    // A peer uses the selected frame's original encounter order.
    Ok(left.cmp(&right))
}

fn listagg_rows<'a>(
    logical: &'a [WindowChannel],
    rows: &'a [usize],
) -> impl Iterator<Item = [(&'a ArrayRef, usize); 5]> {
    rows.iter().map(move |&row| {
        std::array::from_fn(|ordinal| {
            let source = &logical[ordinal];
            (&source.array, source.row(row))
        })
    })
}

impl TrackedWindowPartition<TrackedWindowOwner> {
    fn check_frames(
        &mut self,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut state = FrameScratch::new(&self.allocator)?;
        let mut rows = FrameRows::new(
            &self.prepared,
            &self.logical,
            &self.order,
            &self.allocator,
            &mut state,
            self.json_keys.as_mut(),
            work,
        )?;
        let mut extents = scratch(self.prepared.offsets, &self.allocator)?;
        extents.resize(self.prepared.offsets, 0);
        let source = &self.logical[0];
        let mut last_checked = None;
        for &frame in &self.frames {
            work.step()?;
            let same_frame = rows.state.can_reuse(frame);
            let prefix = rows.fill(frame, work)?;
            match &self.prepared.owner {
                TrackedWindowOwner::Array(_) => {
                    if prefix == 0 {
                        extents.fill(0);
                    }
                    extents[0] = rows.state.rows.len();
                    work.flush()?;
                    for &row in &rows.state.rows[prefix..] {
                        visit_indexed_value_offsets(
                            source.array.as_ref(),
                            source.row(row),
                            1,
                            &mut |ordinal, bytes| {
                                let current = extents.get_mut(ordinal).ok_or_else(|| {
                                    internal("window ARRAY element offset shape changed")
                                })?;
                                *current = current
                                    .checked_add(bytes)
                                    .ok_or(KernelFailure::ResourceExhausted)?;
                                Ok(())
                            },
                            control,
                        )?;
                    }
                }
                TrackedWindowOwner::Listagg(_) => {
                    if !same_frame {
                        last_checked = listagg_emission::emit_window(
                            listagg_rows(&self.logical, &rows.state.rows),
                            &self.allocator,
                            &mut ScalarWork::new(Some(work)),
                            |_, _| Ok(()),
                        )?;
                    }
                    if let Some(extent) = extents.first_mut() {
                        *extent = last_checked.unwrap_or(0);
                    }
                    self.checked.push(last_checked);
                }
                TrackedWindowOwner::Utf8Extrema(kernel) => {
                    let PreparedExtrema::Bytes(kernel) = kernel.as_ref() else {
                        return Err(internal("VARCHAR window uses a foreign extrema owner"));
                    };
                    let mut winner = if prefix == 0 { None } else { last_checked };
                    for &row in &rows.state.rows[prefix..] {
                        winner = kernel.window_candidate(
                            &source.array,
                            source.row(row),
                            winner,
                            work,
                        )?;
                    }
                    if let Some(extent) = extents.first_mut() {
                        let values = source
                            .array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| internal("VARCHAR window offset input is not Utf8"))?;
                        *extent = winner.map_or(0, |row| values.value(row).len());
                    }
                    last_checked = winner;
                    self.checked.push(winner);
                }
            }
            for (ordinal, &units) in extents.iter().enumerate() {
                work.step()?;
                if units > i32::MAX as usize {
                    return Err(window_i32_offset_failure(
                        self.prepared.contract.result_type().data_type(),
                        ordinal,
                        units,
                    ));
                }
                self.geometry.push(units);
            }
        }
        Ok(())
    }

    fn emit_array(
        &mut self,
        selection: Selection<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let DataType::List(field) = self.prepared.contract.result_type().data_type() else {
            return Err(internal("ARRAY window result is not a list"));
        };
        let mut rows = FrameRows::new(
            &self.prepared,
            &self.logical,
            &self.order,
            &self.allocator,
            &mut self.emission,
            self.json_keys.as_mut(),
            work,
        )?;
        let mut lengths = scratch(selection.len(), &self.allocator)?;
        let mut segments = scratch(0, &self.allocator)?;
        let source = &self.logical[0];
        for row in selection.iter() {
            rows.fill(self.frames[row], work)?;
            let items = rows.state.rows.len();
            lengths.push((items != 0).then_some(items));
            for &item in &rows.state.rows {
                work.step()?;
                append_segment(&mut segments, source.row(item), 1, 0, &self.allocator, work)?;
            }
        }
        list_from_segments_in(
            field,
            std::slice::from_ref(&source.array),
            &segments,
            &lengths,
            &self.host,
            &self.allocator,
            work,
        )
    }

    fn emit_listagg(
        &mut self,
        selection: Selection<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        if self.prepared.contract.result_type().data_type() == &DataType::Utf8View {
            return self.emit_listagg_view(selection, work);
        }
        let mut total = 0usize;
        for row in selection.iter() {
            work.step()?;
            total = total
                .checked_add(self.checked[row].unwrap_or(0))
                .ok_or(KernelFailure::ResourceExhausted)?;
        }
        checked_utf8_output_offset(total)?;
        let peak = novarocks_functions::scalar_output_resources::flat_utf8_output_peak(
            total,
            selection.len(),
        )?;
        Ok(with_scalar_output_peak(
            peak,
            Arc::clone(&self.host),
            &self.allocator,
            work,
            |work| {
                let mut rows = FrameRows::new(
                    &self.prepared,
                    &self.logical,
                    &self.order,
                    &self.allocator,
                    &mut self.emission,
                    None,
                    work,
                )?;
                let mut payload = Vec::new();
                payload
                    .try_reserve_exact(total)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                let mut offsets = Vec::new();
                let offsets_count = selection
                    .len()
                    .checked_add(1)
                    .ok_or(KernelFailure::ResourceExhausted)?;
                offsets
                    .try_reserve_exact(offsets_count)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                offsets.push(0i32);
                let mut validity = NullBufferBuilder::new(selection.len());
                for row in selection.iter() {
                    rows.fill(self.frames[row], work)?;
                    let length = listagg_emission::emit_window(
                        listagg_rows(&self.logical, &rows.state.rows),
                        &self.allocator,
                        &mut ScalarWork::new(Some(work)),
                        |piece, work| {
                            if piece.len() > total - payload.len() {
                                return Err(internal("LISTAGG exceeded its checked window output"));
                            }
                            for block in piece.as_bytes().chunks(32 * 1024) {
                                payload.extend_from_slice(block);
                                work.step()?;
                            }
                            Ok(())
                        },
                    )?;
                    if length != self.checked[row] {
                        return Err(internal("LISTAGG changed its checked window value layout"));
                    }
                    validity.append(length.is_some());
                    offsets.push(checked_utf8_output_offset(payload.len())?);
                }
                work.flush()?;
                let array = StringArray::try_new(
                    OffsetBuffer::new(offsets.into()),
                    Buffer::from(payload),
                    validity.finish(),
                )
                .map_err(|_| internal("checked LISTAGG window output could not be built"))?;
                Ok(Arc::new(array) as ArrayRef)
            },
        )?
        .values)
    }

    fn emit_listagg_view(
        &mut self,
        selection: Selection<'_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        use novarocks_functions::selected_copy::ByteViewOutputCharge;
        use novarocks_value_arrays::{
            ByteLayout, ValueFailure,
            build::{ValueBuilder, WriteFailure},
        };
        let failure = |error| match error {
            WriteFailure::Full => KernelFailure::ResourceExhausted,
            WriteFailure::Failure(ValueFailure::Caller(cause)) => cause,
            WriteFailure::Failure(ValueFailure::Value(cause)) => KernelFailure::from_domain(cause),
        };
        let charge = ByteViewOutputCharge::new(Some(&self.host))?;
        let mut grow = |layout| charge.grow(layout);
        let mut rows = FrameRows::new(
            &self.prepared,
            &self.logical,
            &self.order,
            &self.allocator,
            &mut self.emission,
            None,
            work,
        )?;
        let mut output = ValueBuilder::new(ByteLayout::Utf8View);
        let observe = |work: &mut ScalarWork<'_, '_>, units| {
            if units == 0 {
                work.flush()?;
            }
            for _ in 0..units {
                work.step()?;
            }
            Ok(())
        };
        for row in selection.iter() {
            rows.fill(self.frames[row], work)?;
            let mut target = output.begin_row();
            let result = listagg_emission::emit_window(
                listagg_rows(&self.logical, &rows.state.rows),
                &self.allocator,
                &mut ScalarWork::new(Some(work)),
                |piece, work| {
                    target
                        .write_str(piece, &mut grow, &mut |units| observe(work, units))
                        .map_err(failure)
                },
            )?;
            if result != self.checked[row] {
                return Err(internal("LISTAGG changed its checked window value layout"));
            }
            let mut work = ScalarWork::new(Some(work));
            let mut check = |units| observe(&mut work, units);
            if result.is_some() {
                target.commit(&mut grow, &mut check)
            } else {
                target.commit_null(&mut grow, &mut check)
            }
            .map_err(failure)?;
        }
        charge.finish(output, work)
    }

    fn emit_extrema(
        &self,
        selection: Selection<'_>,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut choices = scratch(selection.len(), &self.allocator)?;
        for row in selection.iter() {
            work.step()?;
            choices.push(self.checked[row].map(|source| (0, source)));
        }
        work.flush()?;
        assemble_indexed_values_in(
            self.prepared.contract.result_type().data_type(),
            &[Some(&self.logical[0].array)],
            &choices,
            Arc::clone(&self.host),
            control,
        )
    }
}

impl<S: Strategy> WindowKernelPartition for TrackedWindowPartition<S> {
    fn visit_output_row_offsets(
        &self,
        row: usize,
        visit: &mut dyn FnMut(usize, usize) -> Result<(), KernelFailure>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if row >= self.frames.len() {
            return Err(invalid(
                "tracked window offset request is outside its original partition",
            ));
        }
        let offsets = self.prepared.offsets;
        let start = row * offsets;
        for (ordinal, &bytes) in self.geometry[start..start + offsets].iter().enumerate() {
            control.checkpoint(1)?;
            visit(ordinal, bytes)?;
        }
        Ok(())
    }

    fn evaluate<'selection>(
        &mut self,
        selection: Selection<'selection>,
        row_capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'selection>, KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work, control| {
            if selection.batch_rows() != self.frames.len() || selection.len() > row_capacity {
                return Err(invalid(
                    "tracked window output differs from its original domain or capacity",
                ));
            }
            let values = S::emit(self, selection, work, control)?;
            SelectedValues::try_new_observed(
                selection,
                self.prepared.contract.result_type().data_type(),
                values,
                Box::default(),
                || work.step(),
            )
        });
        if result.is_err() {
            self.closed = true;
        }
        result
    }

    fn finish(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        self.closed = true;
        control.checkpoint(0)
    }

    fn retained_bytes(&self) -> usize {
        self.allocator.metadata_bytes()
            + self.body.remaining_bytes()
            + self.frames.capacity() * size_of::<WindowFrameRows>()
            + (self.logical.capacity() + self.order.capacity()) * size_of::<WindowChannel>()
            + self.saved_bytes
            + self.saved.capacity() * size_of::<S::Saved>()
            + self.geometry.capacity() * size_of::<usize>()
            + self.checked.capacity() * size_of::<Option<usize>>()
            + self.emission.retained_bytes()
            + self
                .prefix
                .as_ref()
                .map_or(0, |state| self.prepared.owner.prefix_bytes(state))
            + self
                .json_keys
                .as_ref()
                .map_or(0, WindowJsonKeys::retained_bytes)
    }
}

impl Strategy for TrackedWindowOwner {
    fn stream(
        prepared: Arc<PreparedTrackedWindow<Self>>,
        class: WindowClass,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        values::start(prepared, class, host, control)
    }

    fn access(&self) -> novarocks_functions::WindowAccess {
        match self {
            Self::Utf8Extrema(_) => novarocks_functions::WindowAccess::Frame,
            Self::Array(_) | Self::Listagg(_) => novarocks_functions::WindowAccess::Partition,
        }
    }

    type Saved = ();
    type Prefix = ();
    fn contract(&self) -> &Arc<AggregateCallContract> {
        self.aggregate()
    }
    fn ignores_repetitions(&self) -> bool {
        matches!(self, Self::Utf8Extrema(_))
    }
    fn array(&self) -> bool {
        matches!(self, Self::Array(_))
    }
    fn check(
        partition: &mut TrackedWindowPartition<Self>,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        partition.check_frames(work, control)
    }
    fn emit(
        partition: &mut TrackedWindowPartition<Self>,
        selection: Selection<'_>,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        match &partition.prepared.owner {
            TrackedWindowOwner::Array(_) => partition.emit_array(selection, work),
            TrackedWindowOwner::Listagg(_) => partition.emit_listagg(selection, work),
            TrackedWindowOwner::Utf8Extrema(_) => partition.emit_extrema(selection, work, control),
        }
    }
}

#[path = "aggregate_window_adapter_tracked/fold.rs"]
mod fold;
pub(crate) use fold::{FrameFold, prepare_fold};

#[path = "aggregate_window_adapter_tracked/stream.rs"]
mod stream;
#[path = "aggregate_window_adapter_tracked/values.rs"]
mod values;
