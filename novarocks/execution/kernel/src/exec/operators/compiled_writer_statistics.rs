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

//! Compiled writer statistics (collect-on-write aggregates).
//!
//! * A writer's partial operator owns one state per prepared partial call
//!   for its one driver: it updates each state from the call's projected
//!   column of every page and emits exactly one intermediate row at finish,
//!   even on empty input. The writer packs that row into sparse
//!   `AGGREGATE_PARTIAL` rows with its own packer, guard and limits.
//! * A finish's final aggregate merges every non-null auxiliary channel of
//!   each `AGGREGATE_PARTIAL` row into one state per call of that row's
//!   target. It groups strictly by target, never by channel, and emits every
//!   target group once at finish in ascending target order.
//! * Each target selects final values in manifest order, sharing their buffers.
//!   Its scalar constant roots evaluate once per final batch over an empty
//!   projection of one row in the declared writer-results port.
//!
//! Every call runs through the exact prepared aggregate handle its compiler
//! attached at its writer site: no implementation is selected by name, no
//! expression arena is read, and the process function set is never
//! consulted. Coverage, completeness and channel-mapping checks stay with the
//! finish operator, identical for every statistics owner.

use super::compiled_writer_failure::{self as failure, IndexKind};
use crate::exec::fragment::error::{
    FragmentBindingError, FragmentBindingErrorKind, FragmentBindingTarget,
};
use crate::exec::pipeline::operator::OperatorLifecycle;
use std::alloc::Layout;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array, new_null_array};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_api::connector::write_stack::{
    WRITE_RELATION_COLUMN_COUNT, target_ordinal_from_wire, target_ordinal_to_wire,
};
use novarocks_functions::{
    AggregateCallContract, AggregateKernelPhase, AggregateStateAllocator, AggregateStateColumn,
    EvaluatedArgument, KernelEvaluationControl, KernelFailure, PreparedAggregateHandle,
    SelectedAggregateMergeInput, SelectedAggregateUpdateInput, Selection,
};
use novarocks_local_program::SlotId;
use novarocks_local_program::{
    LocalProgram, ProgramCallSite, ProgramNodeId, ProgramNodeKind, ProgramStateTemplate,
    StaticLayout,
};

use super::compiled_expression::RuntimeKernelControl;
use super::table_finish::{
    FinishStatisticsCoverage, FinishStatisticsFactory, StatisticsRowsKernel, StatisticsRowsSource,
};
use crate::exec::chunk::{
    ArrayNormalizationStep, Chunk, ChunkSchema, ChunkSchemaRef, ChunkSlotSchema,
};
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory, InputConstructionOwner, InputEncodingPolicy,
    Operator,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::PreparedInput,
    shape::{HydrateInput, Source, SourceKernel, Transform, TransformKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_scalar_types::ValueTypeStorageLifetime;

/// Target bytes of one state backing block of the finish's target groups.
const STATE_BLOCK_BYTES: usize = 64 * 1024;
const MAX_STATES_PER_BLOCK: usize = 4096;

/// A position belongs to the layout that supplied it.
#[derive(Clone, Copy)]
struct InputColumn {
    slot: SlotId,
    position: usize,
}
impl InputColumn {
    fn binding(self, schema: &ChunkSchema) -> Option<&crate::exec::chunk::ChunkSlotSchema> {
        schema
            .slots()
            .get(self.position)
            .filter(|field| field.slot_id() == self.slot)
    }
    fn values(self, chunk: &Chunk) -> ExecutionResult<&ArrayRef> {
        chunk.columns().get(self.position).ok_or_else(|| {
            failure::contract(format_args!(
                "writer input slot {} is absent at position {}",
                self.slot, self.position
            ))
        })
    }
}

/// One prepared writer call: its exact handle and the slot it reads.
#[derive(Clone)]
struct WriterCall {
    handle: PreparedAggregateHandle,
    contract: Arc<AggregateCallContract>,
    input: InputColumn,
}

/// The prepared handle of one writer call site, checked against its phase.
fn writer_call(
    program: &LocalProgram,
    site: ProgramCallSite,
    phase: AggregateKernelPhase,
    input: InputColumn,
) -> ExecutionResult<WriterCall> {
    let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site) else {
        return Err(failure::contract(format_args!(
            "compiled writer call {site:?} has no prepared aggregate"
        )));
    };
    let handle = kernel.clone();
    let contract = Arc::clone(handle.contract());
    if contract.phase() != phase
        || contract.logical_argument_types().len() != 1
        || contract.distinct()
        || !contract.order_keys().is_empty()
    {
        return Err(failure::contract(format_args!(
            "compiled writer call {site:?} is not a single-channel {phase:?} aggregate"
        )));
    }
    Ok(WriterCall {
        handle,
        contract,
        input,
    })
}

fn statistics_work(
    owner: &dyn InputConstructionOwner,
    units: usize,
) -> Result<(), ConstructionFailure> {
    owner.observe(
        0,
        &[],
        ArrayNormalizationStep::InspectConstructionWork { units },
    )
}
fn writer_binding_matches(
    expected: &novarocks_scalar_types::FunctionValueType,
    actual: &novarocks_scalar_types::FunctionValueType,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<bool> {
    enum Failure {
        Source(novarocks_scalar_types::ValueTypeError),
        Creator(ConstructionFailure),
    }
    impl From<novarocks_scalar_types::ValueTypeError> for Failure {
        fn from(value: novarocks_scalar_types::ValueTypeError) -> Self {
            Self::Source(value)
        }
    }
    expected
        .same_physical_binding_ignoring_root_nullability_observed(actual, || {
            statistics_work(owner, 1).map_err(Failure::Creator)
        })
        .map_err(|failure| match failure {
            Failure::Creator(cause) => ExecutionFailure::from(cause),
            Failure::Source(cause) => {
                ConstructionFailure::Source(crate::runtime::task::SharedDomainFailure::new(cause))
                    .into()
            }
        })
}

fn project_statistics_schema(
    layout: &StaticLayout,
    positions: impl ExactSizeIterator<Item = usize>,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<ChunkSchemaRef> {
    if !layout.is_typed() {
        return Err(ConstructionFailure::InvalidSource(
            "writer statistics layout lacks complete typed declarations".into(),
        )
        .into());
    }
    let storage = owner
        .storage_lifetime()
        .retaining_observed(&layout.storage_lifetime(), |layout| owner.request(layout))?;
    owner.request(
        Layout::array::<ChunkSlotSchema>(positions.len()).map_err(|_| {
            ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?,
    )?;
    let mut slots = Vec::new();
    slots.try_reserve_exact(positions.len()).map_err(|_| {
        ConstructionFailure::Control(novarocks_scalar_types::CompileControlError::ResourceExhausted)
    })?;
    for index in positions {
        statistics_work(owner, 3)?;
        let field = layout.schema().fields().get(index).ok_or_else(|| {
            ConstructionFailure::InvalidSource("writer statistics occurrence is absent".into())
        })?;
        let binding = layout.value_binding_at(index).ok_or_else(|| {
            ConstructionFailure::InvalidSource("writer statistics binding is absent".into())
        })?;
        let (_, unique_id) = layout.slot_metadata_at(index).ok_or_else(|| {
            ConstructionFailure::InvalidSource(
                "writer statistics slot declaration is absent".into(),
            )
        })?;
        slots.push(ChunkSlotSchema::try_new_typed_observed::<
            ConstructionFailure,
            _,
        >(
            layout.slots()[index],
            field.clone(),
            binding.clone(),
            unique_id,
            storage.clone(),
            |step| owner.observe(index, &[], step),
        )?);
    }
    let schema = ChunkSchema::try_new_typed_observed::<ConstructionFailure>(
        slots,
        storage,
        |layout| owner.request(layout),
        |units| statistics_work(owner, units),
    )?;
    owner.request(
        novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<ChunkSchema>())
            .map_err(ConstructionFailure::Resource)?,
    )?;
    Ok(Arc::new(schema))
}

fn final_statistics_schema(
    mut calls: PartialCallIter<'_>,
    slots: impl ExactSizeIterator<Item = SlotId>,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<ChunkSchemaRef> {
    use novarocks_scalar_types::{TypedValueBinding, ValueKind, ValueLayout, ValueTypeRef};
    if slots.len() != calls.len() + 1 {
        return Err(ConstructionFailure::InvalidSource(
            "writer final statistics declaration arity differs".into(),
        )
        .into());
    }
    let storage = owner.storage_lifetime();
    owner.request(
        ValueTypeRef::storage_allocation_layout().map_err(ConstructionFailure::Resource)?,
    )?;
    let grouping =
        ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int32), false, storage.clone()).map_err(
            |error| {
                ConstructionFailure::InvalidSource(format!("writer target declaration: {error}"))
            },
        )?;
    owner.request(
        ValueLayout::storage_allocation_layout().map_err(ConstructionFailure::Resource)?,
    )?;
    let grouping_layout =
        ValueLayout::try_new(&DataType::Int32, storage.clone()).map_err(|error| {
            ConstructionFailure::InvalidSource(format!("writer target layout: {error}"))
        })?;
    let grouping = TypedValueBinding::try_new(grouping, grouping_layout).map_err(|error| {
        ConstructionFailure::InvalidSource(format!("writer target binding: {error}"))
    })?;
    owner.request(Layout::array::<ChunkSlotSchema>(slots.len()).map_err(|_| {
        ConstructionFailure::Resource(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        )
    })?)?;
    let mut output = Vec::new();
    output.try_reserve_exact(slots.len()).map_err(|_| {
        ConstructionFailure::Control(novarocks_scalar_types::CompileControlError::ResourceExhausted)
    })?;
    for (at, slot) in slots.enumerate() {
        statistics_work(owner, 1)?;
        let binding = if at == 0 {
            grouping.clone()
        } else {
            calls
                .next()
                .expect("checked final arity")
                .contract
                .final_type()
                .typed_binding()
                .clone()
        };
        let prefix = if at == 0 {
            "write_target_ordinal"
        } else {
            "final_aggregate_"
        };
        let mut digits = [0u8; 20];
        let mut start = digits.len();
        if at != 0 {
            let mut ordinal = at - 1;
            loop {
                start -= 1;
                digits[start] = b'0' + (ordinal % 10) as u8;
                ordinal /= 10;
                if ordinal == 0 {
                    break;
                }
            }
        }
        let len = prefix.len() + digits.len() - start;
        owner.request(Layout::array::<u8>(len).map_err(|_| {
            ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?)?;
        let mut name = String::new();
        name.try_reserve_exact(len).map_err(|_| {
            ConstructionFailure::Control(
                novarocks_scalar_types::CompileControlError::ResourceExhausted,
            )
        })?;
        name.push_str(prefix);
        for &digit in &digits[start..] {
            name.push(char::from(digit));
        }
        statistics_work(owner, len)?;
        owner.request(
            novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<Field>())
                .map_err(ConstructionFailure::Resource)?,
        )?;
        let field = Arc::new(Field::new(
            name,
            binding.data_type().clone(),
            binding.nullable(),
        ));
        output.push(ChunkSlotSchema::try_new_typed_observed::<
            ConstructionFailure,
            _,
        >(
            slot,
            field,
            binding,
            None,
            storage.clone(),
            |step| owner.observe(at, &[], step),
        )?);
    }
    let schema = ChunkSchema::try_new_typed_observed::<ConstructionFailure>(
        output,
        storage,
        |layout| owner.request(layout),
        |units| statistics_work(owner, units),
    )?;
    owner.request(
        novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<ChunkSchema>())
            .map_err(ConstructionFailure::Resource)?,
    )?;
    Ok(Arc::new(schema))
}

/// Both hosts lend the same exact immutable prepared handles to one runtime.
#[derive(Clone)]
enum PartialCallSource {
    Compiled {
        calls: Arc<[WriterCall]>,
        positions: Arc<[usize]>,
    },
    #[cfg(test)]
    Prepared(novarocks_local_program::PreparedWriterAggregateCalls),
}
struct PartialCallRef<'a> {
    handle: &'a PreparedAggregateHandle,
    contract: &'a Arc<AggregateCallContract>,
    input: InputColumn,
}
enum PartialCallIter<'a> {
    Compiled(std::slice::Iter<'a, WriterCall>),
    #[cfg(test)]
    Prepared(std::slice::Iter<'a, novarocks_local_program::PreparedWriterAggregateCall>),
}
impl<'a> Iterator for PartialCallIter<'a> {
    type Item = PartialCallRef<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Compiled(calls) => calls.next().map(|call| PartialCallRef {
                handle: &call.handle,
                contract: &call.contract,
                input: call.input,
            }),
            #[cfg(test)]
            Self::Prepared(calls) => calls.next().map(|call| PartialCallRef {
                handle: call.handle(),
                contract: call.handle().contract(),
                input: InputColumn {
                    slot: call.input(),
                    position: call.input_position(),
                },
            }),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}
impl ExactSizeIterator for PartialCallIter<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Compiled(calls) => calls.len(),
            #[cfg(test)]
            Self::Prepared(calls) => calls.len(),
        }
    }
}
enum PartialPositionIter<'a> {
    Compiled(std::iter::Copied<std::slice::Iter<'a, usize>>),
    #[cfg(test)]
    Prepared(std::slice::Iter<'a, novarocks_local_program::PreparedWriterAggregateCall>),
}
impl Iterator for PartialPositionIter<'_> {
    type Item = usize;
    fn next(&mut self) -> Option<usize> {
        match self {
            Self::Compiled(values) => values.next(),
            #[cfg(test)]
            Self::Prepared(values) => values.next().map(|call| call.output_position()),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}
impl ExactSizeIterator for PartialPositionIter<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Compiled(values) => values.len(),
            #[cfg(test)]
            Self::Prepared(values) => values.len(),
        }
    }
}
impl PartialCallSource {
    fn len(&self) -> usize {
        match self {
            Self::Compiled { calls, .. } => calls.len(),
            #[cfg(test)]
            Self::Prepared(calls) => calls.calls().len(),
        }
    }
    fn iter(&self) -> PartialCallIter<'_> {
        match self {
            Self::Compiled { calls, .. } => PartialCallIter::Compiled(calls.iter()),
            #[cfg(test)]
            Self::Prepared(calls) => PartialCallIter::Prepared(calls.calls().iter()),
        }
    }
    fn positions(&self) -> PartialPositionIter<'_> {
        match self {
            Self::Compiled { positions, .. } => {
                PartialPositionIter::Compiled(positions.iter().copied())
            }
            #[cfg(test)]
            Self::Prepared(calls) => PartialPositionIter::Prepared(calls.calls().iter()),
        }
    }
}

/// Each driver's partial statistics of one compiled writer.
pub(crate) struct WriterPartialOperatorFactory {
    name: String,
    calls: PartialCallSource,
    /// Immutable source declarations; runtime schema storage is created by prepare.
    output_layout: StaticLayout,
    error: Arc<RuntimeErrorState>,
}

impl WriterPartialOperatorFactory {
    pub(super) fn output_positions(&self) -> impl Iterator<Item = usize> + '_ {
        self.calls.positions()
    }

    #[cfg(test)]
    /// The PlanTree/local host already prepared its independent frozen calls.
    /// Create only this runtime header under the actual installed preparation
    /// owner, retaining that finite responsibility through the last operator.
    pub(crate) fn create_prepared_in(
        calls: novarocks_local_program::PreparedWriterAggregateCalls,
        input_layout: StaticLayout,
        output_layout: StaticLayout,
        error: Arc<RuntimeErrorState>,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Box<dyn Operator>> {
        if calls.phase() != AggregateKernelPhase::Partial
            || !input_layout.is_typed()
            || !output_layout.is_typed()
        {
            return Err(ConstructionFailure::InvalidSource(
                "writer prepared source changes its phase or complete layouts".into(),
            )
            .into());
        }
        const NAME: &str = "COMPILED_WRITER_PARTIAL_AGGREGATE";
        owner.request(Layout::array::<u8>(NAME.len()).map_err(|_| {
            ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?)?;
        let name = NAME.to_owned();
        owner.request(Layout::new::<WriterPartialStep>())?;
        Ok(Box::new(Transform::hydrating(WriterPartialOperator {
            name,
            calls: PartialCallSource::Prepared(calls),
            output_layout,
            #[cfg(test)]
            input_layout: Some(input_layout),
            _creation: Some(owner.storage_lifetime()),
            output: None,
            construction: None,
            control: RuntimeKernelControl::new(error),

            states: None,
            input: None,
            finishing: false,
        })))
    }

    /// The partial statistics of local writer `node`, or `None` when it
    /// collects none.
    pub(crate) fn try_new(
        program: &LocalProgram,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Option<Self>> {
        let at = node.index();
        let graph_node = program.graph().nodes().get(at).ok_or_else(|| {
            failure::missing(format_args!("missing compiled table writer node {at}"))
        })?;
        let ProgramNodeKind::TableWriter {
            projection,
            writer_multiplex_layout,
            partial_aggregates,
            ..
        } = graph_node.kind()
        else {
            return Err(failure::contract(format_args!(
                "compiled node {at} is not a TableWriter"
            )));
        };
        if partial_aggregates.is_empty() {
            return Ok(None);
        }
        let mut calls = Vec::with_capacity(partial_aggregates.len());
        let mut output_positions = Vec::with_capacity(partial_aggregates.len());
        for (ordinal_in_node, call) in partial_aggregates.iter().enumerate() {
            let site = ProgramCallSite::WriterPartial {
                node,
                call: failure::index(IndexKind::PartialCall, ordinal_in_node)?,
            };
            let Some(input) = projection.layout.slot_position(call.input_slot_id) else {
                return Err(failure::contract(format_args!(
                    "compiled writer partial call {site:?} reads slot {} outside its projection",
                    call.input_slot_id
                )));
            };
            let output = writer_multiplex_layout.slot_position(call.intermediate_slot_id)
                .filter(|ordinal| *ordinal >= WRITE_RELATION_COLUMN_COUNT)
                .ok_or_else(|| {
                    failure::contract(format_args!(
                        "compiled writer partial call {site:?} writes slot {} outside its auxiliary channels",
                        call.intermediate_slot_id
                    ))
                })?;
            let prepared = writer_call(
                program,
                site,
                AggregateKernelPhase::Partial,
                InputColumn {
                    slot: call.input_slot_id,
                    position: input,
                },
            )?;
            let binding = writer_multiplex_layout
                .value_binding_at(output)
                .ok_or_else(|| {
                    failure::contract(format_args!(
                        "compiled writer partial call {site:?} channel lacks a typed declaration"
                    ))
                })?;
            let declared =
                novarocks_scalar_types::FunctionValueType::try_from_typed_binding(binding.clone())
                    .map_err(ExecutionFailure::from_domain)?;
            let intermediate = prepared.contract.intermediate_type();
            if !intermediate.same_physical_binding_ignoring_root_nullability_observed::<novarocks_scalar_types::ValueTypeError>(
                &declared, || Ok(()),
            ).map_err(ExecutionFailure::from_domain)?
                || (intermediate.nullable() && !declared.nullable())
            {
                return Err(failure::contract(format_args!(
                    "compiled writer partial call {site:?} state differs from its channel"
                )));
            }
            output_positions.push(output);
            calls.push(prepared);
        }
        Ok(Some(Self {
            name: format!("COMPILED_WRITER_PARTIAL_AGGREGATE (node={at})"),
            calls: PartialCallSource::Compiled {
                calls: Arc::from(calls),
                positions: Arc::from(output_positions),
            },
            output_layout: writer_multiplex_layout.clone(),
            error,
        }))
    }
}

impl OperatorFactory for WriterPartialOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(WriterPartialOperator {
            name: self.name.clone(),
            calls: self.calls.clone(),
            output_layout: self.output_layout.clone(),
            #[cfg(test)]
            input_layout: None,
            _creation: None,
            output: None,
            construction: None,
            control: RuntimeKernelControl::new(Arc::clone(&self.error)),

            states: None,
            input: None,
            finishing: false,
        }))
    }
}

#[cfg(test)]
type WriterPartialStep = Transform<WriterPartialOperator, HydrateInput>;

/// One driver's partial statistics: one state per call, all in one group.
struct WriterPartialOperator {
    name: String,
    calls: PartialCallSource,
    output_layout: StaticLayout,
    #[cfg(test)]
    input_layout: Option<StaticLayout>,
    _creation: Option<ValueTypeStorageLifetime>,
    output: Option<ChunkSchemaRef>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    control: RuntimeKernelControl,

    /// One column per call, each holding exactly its driver's one state.
    states: Option<Vec<AggregateStateColumn>>,
    input: Option<Chunk>,
    finishing: bool,
}

impl WriterPartialOperator {
    fn ensure_states(&mut self) -> ExecutionResult<()> {
        if self.output.is_none() {
            return Err(ConstructionFailure::MissingOwner.into());
        }
        if self.states.is_some() {
            return Ok(());
        }

        let allocator: Arc<dyn AggregateStateAllocator> = self.control.state_host();
        let mut states = Vec::with_capacity(self.calls.len());
        for call in self.calls.iter() {
            let mut column = AggregateStateColumn::try_new(
                call.handle.clone(),
                Arc::clone(&allocator),
                NonZeroUsize::MIN,
            )?;
            column.push(&self.control)?;
            states.push(column);
        }
        self.states = Some(states);
        Ok(())
    }

    fn consume(&mut self, chunk: &Chunk) -> ExecutionResult<()> {
        self.ensure_states()?;
        // Preparation has already adapted this receiver's declared demands.
        // The writer keeps its independently prepared connector view.
        let rows = chunk.len();
        let mapping = vec![0usize; rows];
        let states = self.states.as_mut().expect("states were created");
        for (call, column) in self.calls.iter().zip(states.iter_mut()) {
            let values = call.input.values(chunk)?;
            let arguments = [EvaluatedArgument::Column(values)];
            let source = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                call.input
                    .binding(chunk.chunk_schema())
                    .ok_or_else(|| {
                        ConstructionFailure::InvalidSource(
                            "writer typed input slot is absent".into(),
                        )
                    })?
                    .typed_binding()
                    .clone(),
            )
            .map_err(|cause| {
                ConstructionFailure::Source(crate::runtime::task::SharedDomainFailure::new(cause))
            })?;
            let encoding = call.handle.argument_encoding(0)?;
            let input = SelectedAggregateUpdateInput::try_new_with_typed_sources(
                call.contract.as_ref(),
                Selection::all(rows),
                &arguments,
                &[],
                &[&source],
                &[],
                &[encoding],
                &self.control,
            )?;
            let mut frame =
                column.prepare_update_batch_evaluation(&mapping, input, &self.control)?;
            frame.run(&self.control)?;
        }
        Ok(())
    }

    /// The driver's one intermediate row; the empty input's is each call's
    /// initial state.
    fn emit(&mut self) -> ExecutionResult<Chunk> {
        self.ensure_states()?;
        let states = self.states.as_ref().expect("states were created");
        let output = self
            .output
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let owner = self.control.construction_owner(output.as_ref())?;
        owner.request(Layout::array::<ArrayRef>(states.len()).map_err(|_| {
            ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?)?;
        let mut columns = Vec::new();
        columns.try_reserve_exact(states.len()).map_err(|_| {
            ConstructionFailure::Control(
                novarocks_scalar_types::CompileControlError::ResourceExhausted,
            )
        })?;
        for column in states {
            columns.push(column.emit_evaluation(&[0], 1, &self.control)?);
        }
        Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            Arc::clone(output),
            columns,
            1,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )
        .map_err(Into::into)
    }
}

impl OperatorLifecycle for WriterPartialOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.control.bind_construction_factory(factory.clone());
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        let factory = self
            .construction
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let owner = factory.begin_compiled_layout_construction(&self.output_layout)?;
        #[cfg(test)]
        if let (PartialCallSource::Prepared(source), Some(input)) =
            (&self.calls, &self.input_layout)
        {
            for call in source.calls() {
                statistics_work(owner.as_ref(), 1)?;
                let actual_input = input.value_binding(call.input()).ok_or_else(|| {
                    ConstructionFailure::InvalidSource(
                        "writer prepared input slot is outside its projection".into(),
                    )
                })?;
                let expected_input = call
                    .handle()
                    .contract()
                    .logical_argument_types()
                    .next()
                    .ok_or_else(|| {
                        ConstructionFailure::InvalidSource(
                            "writer prepared logical input is absent".into(),
                        )
                    })?;
                let actual_input =
                    novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                        actual_input.clone(),
                    )
                    .map_err(|cause| {
                        ConstructionFailure::Source(crate::runtime::task::SharedDomainFailure::new(
                            cause,
                        ))
                    })?;
                if !writer_binding_matches(expected_input, &actual_input, owner.as_ref())?
                    || actual_input.nullable() && !expected_input.nullable()
                {
                    return Err(ConstructionFailure::InvalidSource(
                        "writer prepared input differs from its complete channel".into(),
                    )
                    .into());
                }
                let ordinal = call.output_position();
                if self.output_layout.slots().get(ordinal) != Some(&call.output()) {
                    return Err(ConstructionFailure::InvalidSource(
                        "writer prepared output occurrence differs from its relation".into(),
                    )
                    .into());
                }
                let output = self
                    .output_layout
                    .value_binding_at(ordinal)
                    .ok_or_else(|| {
                        ConstructionFailure::InvalidSource(
                            "writer prepared output lacks its complete channel".into(),
                        )
                    })?;
                let output = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                    output.clone(),
                )
                .map_err(|cause| {
                    ConstructionFailure::Source(crate::runtime::task::SharedDomainFailure::new(
                        cause,
                    ))
                })?;
                let expected = call.handle().contract().intermediate_type();
                if !writer_binding_matches(expected, &output, owner.as_ref())?
                    || expected.nullable() && !output.nullable()
                {
                    return Err(ConstructionFailure::InvalidSource(
                        "writer prepared intermediate differs from its complete channel".into(),
                    )
                    .into());
                }
            }
        }
        self.output = Some(project_statistics_schema(
            &self.output_layout,
            self.calls.positions(),
            owner.as_ref(),
        )?);
        Ok(())
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.input = None;
        self.states = None;
        Ok(())
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.begin_exit()
    }
    fn cancel(&mut self) {
        self.input = None;
        self.states = None;
    }
}

impl InputEncodingPolicy for WriterPartialOperator {
    fn retains_encoded_path(
        &self,
        occurrence: crate::exec::pipeline::operator::EncodedValueOccurrence<'_>,
    ) -> bool {
        self.calls
            .iter()
            .filter(|call| call.input.slot == occurrence.slot)
            .all(|call| {
                occurrence.path.is_empty()
                    && matches!(occurrence.carrier, DataType::Dictionary(key, values) if key.as_ref() == &DataType::Int32 && matches!(values.as_ref(), DataType::Utf8 | DataType::LargeUtf8))
                    && call.handle.argument_encoding(0)
                        .is_ok_and(|token| token.accepts_root_int32_string_dictionary())
            })
    }
}
impl TransformKernel for WriterPartialOperator {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.input = Some(input.into_uncovered_chunk()?);
        self.drive(ctx)
    }
    fn drive(&mut self, _ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(chunk) = self.input.take() {
            let rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
            if !chunk.is_empty() {
                self.consume(&chunk)?;
            }
            return Ok(StepResult::new(None, NextStep::NeedInput, rows));
        }
        if self.finishing {
            let output = self.emit()?;
            self.states = None;
            return Ok(StepResult::new(Some(output), NextStep::Finished, 0));
        }
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.finishing = true;
        self.drive(ctx)
    }
}

/// The final calls and the final batch positions in each target's manifest order.
pub(crate) struct CompiledFinishStatistics {
    node: ProgramNodeId,
    calls: Arc<[WriterCall]>,
    /// The finish's final aggregate output: the grouping channel followed
    /// by one final channel per call.
    final_layout: StaticLayout,
    final_slots: Arc<[SlotId]>,
    grouping: InputColumn,
    positions: Arc<BTreeMap<u32, Vec<usize>>>,
    error: Arc<RuntimeErrorState>,
}

impl CompiledFinishStatistics {
    /// The statistics of local finish `node` with their coverage facts, or
    /// `None` when it carries none.
    pub(crate) fn try_new(
        program: &Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Option<(FinishStatisticsCoverage, Arc<Self>)>> {
        let at = node.index();
        let graph_node = program.graph().nodes().get(at).ok_or_else(|| {
            failure::missing(format_args!("missing compiled table finish node {at}"))
        })?;
        let ProgramNodeKind::TableFinish {
            writer_multiplex_layout,
            root_result_layout,
            final_aggregates,
            ..
        } = graph_node.kind()
        else {
            return Err(failure::contract(format_args!(
                "compiled node {at} is not a TableFinish"
            )));
        };
        let invalid = |what: std::fmt::Arguments<'_>| {
            failure::contract(format_args!(
                "compiled table finish at local node {at} {what}"
            ))
        };
        let statistics = match (
            &final_aggregates.statistics,
            final_aggregates.calls.is_empty(),
        ) {
            (None, true) => return Ok(None),
            (Some(statistics), false) => statistics,
            _ => {
                return Err(invalid(format_args!(
                    "has final aggregates and statistics targets that are not both present"
                )));
            }
        };
        let grouping = writer_multiplex_layout
            .slot_position(statistics.grouping_input_slot_id)
            .ok_or_else(|| invalid(format_args!("groups by a slot outside its writer relation")))?;
        if grouping != 1
            || writer_multiplex_layout.schema().field(grouping).data_type() != &DataType::Int32
            || writer_multiplex_layout
                .schema()
                .field(grouping)
                .is_nullable()
        {
            return Err(invalid(format_args!(
                "requires the non-null Int32 target ordinal at position 1"
            )));
        }
        let mut calls = Vec::with_capacity(final_aggregates.calls.len());
        let mut slots = vec![statistics.grouping_output_slot_id];
        for (call_ordinal, call) in final_aggregates.calls.iter().enumerate() {
            let site = ProgramCallSite::WriterFinal {
                node,
                call: failure::index(IndexKind::FinalCall, call_ordinal)?,
            };
            let input = writer_multiplex_layout
                .slot_position(call.intermediate_input_slot_id)
                .filter(|ordinal| *ordinal >= WRITE_RELATION_COLUMN_COUNT)
                .ok_or_else(|| {
                    invalid(format_args!(
                        "final call {call_ordinal} reads slot {} outside its auxiliary channels",
                        call.intermediate_input_slot_id
                    ))
                })?;
            let prepared = writer_call(
                program,
                site,
                AggregateKernelPhase::Final,
                InputColumn {
                    slot: call.intermediate_input_slot_id,
                    position: input,
                },
            )?;
            if writer_multiplex_layout.schema().field(input).data_type()
                != prepared.contract.intermediate_type().data_type()
            {
                return Err(invalid(format_args!(
                    "final call {call_ordinal} reads a channel of another state type"
                )));
            }
            slots.push(call.final_output_slot_id);
            calls.push(prepared);
        }

        // Position zero is the actual grouping column.
        let by_slot: BTreeMap<_, _> = slots
            .iter()
            .copied()
            .enumerate()
            .skip(1)
            .map(|(position, slot)| (slot, position))
            .collect();
        let mut positions = BTreeMap::new();

        for target in &statistics.targets {
            let mut selected = Vec::with_capacity(target.final_output_slots.len());
            for (ordinal, slot) in target.final_output_slots.iter().enumerate() {
                let position = *by_slot
                    .get(slot)
                    .ok_or_else(|| invalid(format_args!("references unknown final slot {slot}")))?;
                let field = root_result_layout
                    .schema()
                    .fields()
                    .get(8 + ordinal)
                    .ok_or_else(|| {
                        invalid(format_args!("has no Root statistics column {ordinal}"))
                    })?;
                if field.data_type() != &DataType::Binary
                    || !field.is_nullable()
                    || calls[position - 1].contract.final_type().data_type() != field.data_type()
                {
                    return Err(invalid(format_args!(
                        "final slot {slot} differs from statistics column {ordinal}"
                    )));
                }
                selected.push(position);
            }
            if positions
                .insert(target.write_target_ordinal, selected)
                .is_some()
            {
                return Err(invalid(format_args!(
                    "repeats statistics target {}",
                    target.write_target_ordinal
                )));
            }
        }
        let positions = Arc::new(positions);
        let mut channel_to_call =
            vec![None; writer_multiplex_layout.slots().len() - WRITE_RELATION_COLUMN_COUNT];
        for (ordinal, call) in calls.iter().enumerate() {
            let channel = call.input.position - WRITE_RELATION_COLUMN_COUNT;
            channel_to_call[channel].get_or_insert(ordinal);
        }
        let coverage = FinishStatisticsCoverage {
            calls: calls.len(),
            channel_to_call: channel_to_call.into(),
            positions: Arc::clone(&positions),
        };
        Ok(Some((
            coverage,
            Arc::new(Self {
                node,
                calls: Arc::from(calls),
                final_layout: writer_multiplex_layout.clone(),
                final_slots: Arc::from(slots),
                grouping: InputColumn {
                    slot: statistics.grouping_input_slot_id,
                    position: grouping,
                },
                positions,
                error,
            }),
        )))
    }
}

impl FinishStatisticsFactory for CompiledFinishStatistics {
    fn final_aggregate(
        &self,
        _state: &RuntimeState,
        factory: &dyn InputConstructionFactory,
    ) -> ExecutionResult<Box<dyn Operator>> {
        let owner = factory.begin_compiled_layout_construction(&self.final_layout)?;
        let mut node = self.node.index();
        let mut digits = 1usize;
        while node >= 10 {
            digits += 1;
            node /= 10;
        }
        let bytes = "COMPILED_WRITER_FINAL_AGGREGATE (node=)".len() + digits;
        owner.request(Layout::array::<u8>(bytes).map_err(|_| KernelFailure::ResourceExhausted)?)?;
        let mut name = String::new();
        name.try_reserve_exact(bytes)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        use std::fmt::Write;
        write!(
            &mut name,
            "COMPILED_WRITER_FINAL_AGGREGATE (node={})",
            self.node.index()
        )
        .expect("String formatting cannot fail");
        owner.request(Layout::new::<WriterFinalAggregationStep>())?;
        Ok(Box::new(Transform::hydrating(
            WriterFinalAggregationOperator {
                name,
                calls: FinalCallSource::Compiled(Arc::clone(&self.calls)),
                grouping: self.grouping,
                output_layout: Some(self.final_layout.clone()),
                input_schema: None,
                _creation: Some(owner.storage_lifetime()),
                output_slots: FinalOutputSlots::Compiled(Arc::clone(&self.final_slots)),
                output: None,
                construction: None,
                control: RuntimeKernelControl::new(Arc::clone(&self.error)),

                states: None,
                groups: BTreeMap::new(),
            },
        )))
    }

    fn statistics_rows(
        &self,
        receiver: &RuntimeKernelControl,
        final_chunk: Chunk,
        root_schema: ChunkSchemaRef,

        factory: Arc<dyn InputConstructionFactory>,
    ) -> ExecutionResult<Box<dyn StatisticsRowsSource>> {
        if !root_schema.is_typed() || !final_chunk.chunk_schema().is_typed() {
            return Err(ConstructionFailure::MissingOwner.into());
        }

        let owner = factory.begin_typed_construction(&root_schema)?;
        let mut control = receiver.for_receiver();
        control.bind_construction_factory(Arc::clone(&factory));
        if final_chunk.chunk_schema().slot_ids() != self.final_slots.as_ref() {
            return Err(failure::contract(format_args!(
                "final batch layout differs from prepared statistics slots"
            )));
        }
        let groups = &final_chunk.columns()[0];
        let groups = groups
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                ExecutionFailure::from(FragmentBindingError::new(
                    FragmentBindingTarget::Program,
                    FragmentBindingErrorKind::SchemaMismatch,
                    "table finish final aggregate grouping output is not Int32",
                ))
            })?;
        owner.request(
            Layout::array::<u32>(groups.len()).map_err(|_| KernelFailure::ResourceExhausted)?,
        )?;
        let mut targets = Vec::new();
        targets
            .try_reserve_exact(groups.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for row in 0..groups.len() {
            control.checkpoint(1)?;
            if groups.is_null(row) {
                return Err(ExecutionFailure::from(FragmentBindingError::new(
                    FragmentBindingTarget::Program,
                    FragmentBindingErrorKind::SchemaMismatch,
                    "table finish final aggregate produced a null grouping key",
                )));
            }
            let target = target_ordinal_from_wire(groups.value(row)).map_err(|cause| {
                crate::runtime::task::connector_failure::ConnectorCallFailure::new(
                    crate::runtime::task::connector_failure::ConnectorOperation::DecodeWriteTarget,
                    cause,
                )
            })?;
            if !self.positions.contains_key(&target.get()) {
                return Err(failure::contract(format_args!(
                    "final batch contains unexpected statistics target {}",
                    target.get()
                )));
            }
            targets.push(target.get());
        }
        owner.request(Layout::new::<Source<WriterStatisticsRows>>())?;
        Ok(Box::new(Source::new(WriterStatisticsRows {
            final_chunk,
            positions: Arc::clone(&self.positions),
            root_schema,
            targets,
            next: 0,

            factory,
            control,
            _storage: owner.storage_lifetime(),
        })))
    }
}

#[derive(Clone)]
enum FinalCallSource {
    Compiled(Arc<[WriterCall]>),
    #[cfg(test)]
    Prepared(novarocks_local_program::PreparedWriterAggregateCalls),
}
impl FinalCallSource {
    fn len(&self) -> usize {
        match self {
            Self::Compiled(calls) => calls.len(),
            #[cfg(test)]
            Self::Prepared(calls) => calls.calls().len(),
        }
    }
    fn iter(&self) -> PartialCallIter<'_> {
        match self {
            Self::Compiled(calls) => PartialCallIter::Compiled(calls.iter()),
            #[cfg(test)]
            Self::Prepared(calls) => PartialCallIter::Prepared(calls.calls().iter()),
        }
    }
}
#[derive(Clone)]
enum FinalOutputSlots {
    Compiled(Arc<[SlotId]>),
    #[cfg(test)]
    Prepared {
        grouping: SlotId,
        calls: novarocks_local_program::PreparedWriterAggregateCalls,
    },
}
enum FinalSlotIter<'a> {
    Compiled(std::iter::Copied<std::slice::Iter<'a, SlotId>>),
    #[cfg(test)]
    Prepared {
        grouping: Option<SlotId>,
        calls: std::slice::Iter<'a, novarocks_local_program::PreparedWriterAggregateCall>,
    },
}
impl Iterator for FinalSlotIter<'_> {
    type Item = SlotId;
    fn next(&mut self) -> Option<SlotId> {
        match self {
            Self::Compiled(slots) => slots.next(),
            #[cfg(test)]
            Self::Prepared { grouping, calls } => grouping
                .take()
                .or_else(|| calls.next().map(|call| call.output())),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}
impl ExactSizeIterator for FinalSlotIter<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Compiled(slots) => slots.len(),
            #[cfg(test)]
            Self::Prepared { grouping, calls } => usize::from(grouping.is_some()) + calls.len(),
        }
    }
}
impl FinalOutputSlots {
    fn iter(&self) -> FinalSlotIter<'_> {
        match self {
            Self::Compiled(slots) => FinalSlotIter::Compiled(slots.iter().copied()),
            #[cfg(test)]
            Self::Prepared { grouping, calls } => FinalSlotIter::Prepared {
                grouping: Some(*grouping),
                calls: calls.calls().iter(),
            },
        }
    }
}

#[cfg(test)]
fn prepared_final_in(
    calls: novarocks_local_program::PreparedWriterAggregateCalls,
    grouping_input: SlotId,
    grouping_output: SlotId,
    input_schema: ChunkSchemaRef,
    error: Arc<RuntimeErrorState>,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<Box<WriterFinalAggregationStep>> {
    if calls.phase() != AggregateKernelPhase::Final || !input_schema.is_typed() {
        return Err(ConstructionFailure::InvalidSource(
            "writer final preparation is not complete".into(),
        )
        .into());
    }
    const NAME: &str = "PREPARED_WRITER_FINAL_AGGREGATE";
    owner
        .request(Layout::array::<u8>(NAME.len()).map_err(|_| KernelFailure::ResourceExhausted)?)?;
    let mut name = String::new();
    name.try_reserve_exact(NAME.len())
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    name.push_str(NAME);
    owner.request(Layout::new::<WriterFinalAggregationStep>())?;
    Ok(Box::new(Transform::hydrating(
        WriterFinalAggregationOperator {
            name,
            output_slots: FinalOutputSlots::Prepared {
                grouping: grouping_output,
                calls: calls.clone(),
            },
            calls: FinalCallSource::Prepared(calls),
            grouping: InputColumn {
                slot: grouping_input,
                position: input_schema.index_of(grouping_input).ok_or_else(|| {
                    ConstructionFailure::InvalidSource(
                        "writer final grouping source is absent".into(),
                    )
                })?,
            },
            output_layout: None,
            input_schema: Some(input_schema),
            _creation: Some(owner.storage_lifetime()),
            output: None,
            construction: None,
            control: RuntimeKernelControl::new(error),

            states: None,
            groups: BTreeMap::new(),
        },
    )))
}

type WriterFinalAggregationStep = Transform<WriterFinalAggregationOperator, HydrateInput>;

/// The finish's final aggregate: one state per call of each target group.
struct WriterFinalAggregationOperator {
    name: String,
    calls: FinalCallSource,
    grouping: InputColumn,
    output_layout: Option<StaticLayout>,
    input_schema: Option<ChunkSchemaRef>,
    _creation: Option<ValueTypeStorageLifetime>,
    output_slots: FinalOutputSlots,
    output: Option<ChunkSchemaRef>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    control: RuntimeKernelControl,

    /// One column per call; every column holds one state per target group.
    states: Option<Vec<AggregateStateColumn>>,
    /// Each target's group index, in ascending target order.
    groups: BTreeMap<u32, usize>,
}

impl WriterFinalAggregationOperator {
    fn ensure_states(&mut self) -> ExecutionResult<()> {
        if self.output.is_none() {
            return Err(ConstructionFailure::MissingOwner.into());
        }
        if self.states.is_some() {
            return Ok(());
        }

        let allocator: Arc<dyn AggregateStateAllocator> = self.control.state_host();
        let mut states = Vec::with_capacity(self.calls.len());
        for call in self.calls.iter() {
            let stride = call.handle.state_layout().pad_to_align().size().max(1);
            let per_block = (STATE_BLOCK_BYTES / stride).clamp(1, MAX_STATES_PER_BLOCK);
            states.push(AggregateStateColumn::try_new(
                call.handle.clone(),
                Arc::clone(&allocator),
                NonZeroUsize::new(per_block).expect("clamped to at least one state"),
            )?);
        }
        self.states = Some(states);
        Ok(())
    }

    /// Each row's target group, creating a target's group with one initial
    /// state per call on its first row.
    fn assign_groups(&mut self, chunk: &Chunk) -> ExecutionResult<Vec<usize>> {
        let targets = self.grouping.values(chunk)?;
        let targets = targets
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                ExecutionFailure::from(FragmentBindingError::new(
                    FragmentBindingTarget::Program,
                    FragmentBindingErrorKind::SchemaMismatch,
                    "table finish target ordinal is not Int32",
                ))
            })?;
        let mut mapping = Vec::with_capacity(targets.len());
        for row in 0..targets.len() {
            if targets.is_null(row) {
                return Err(ExecutionFailure::from(FragmentBindingError::new(
                    FragmentBindingTarget::Program,
                    FragmentBindingErrorKind::SchemaMismatch,
                    "table finish received an aggregate partial with a null target ordinal",
                )));
            }
            let target = target_ordinal_from_wire(targets.value(row))
                .map_err(|cause| crate::runtime::task::connector_failure::ConnectorCallFailure::new(crate::runtime::task::connector_failure::ConnectorOperation::DecodeWriteTarget, cause))?
                .get();
            let next = self.groups.len();
            let group = *self.groups.entry(target).or_insert(next);
            if group == next {
                let states = self.states.as_mut().expect("states were created");
                for column in states.iter_mut() {
                    column.push(&self.control)?;
                }
            }
            mapping.push(group);
        }
        Ok(mapping)
    }

    fn consume(&mut self, chunk: &Chunk) -> ExecutionResult<()> {
        if !chunk.chunk_schema().is_typed() {
            return Err(ConstructionFailure::InvalidSource(
                "writer final input lacks its complete declaration".into(),
            )
            .into());
        }
        let grouping = self.grouping.binding(chunk.chunk_schema()).ok_or_else(|| {
            ConstructionFailure::InvalidSource("writer final grouping occurrence is absent".into())
        })?;
        if grouping.typed_binding().value_type().kind()
            != &novarocks_scalar_types::ValueKind::Scalar(DataType::Int32)
        {
            return Err(ConstructionFailure::InvalidSource(
                "writer final grouping domain changed".into(),
            )
            .into());
        }
        for call in self.calls.iter() {
            let slot = call.input.binding(chunk.chunk_schema()).ok_or_else(|| {
                ConstructionFailure::InvalidSource("writer final state occurrence is absent".into())
            })?;
            let actual = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                slot.typed_binding().clone(),
            )
            .map_err(|_| {
                ConstructionFailure::InvalidSource(
                    "writer final state declaration is invalid".into(),
                )
            })?;
            // Sparse multiplex rows explicitly permit absent channel values.
            // The merge selection removes only those root NULLs; every nested
            // domain, child NULL promise and exact value layout remains fixed.
            if !actual.same_physical_binding_ignoring_root_nullability_observed(
                call.contract.intermediate_type(),
                || self.control.checkpoint(1),
            )? {
                return Err(ConstructionFailure::InvalidSource(
                    "writer final state differs from its complete selected declaration".into(),
                )
                .into());
            }
        }
        self.ensure_states()?;
        let mapping = self.assign_groups(chunk)?;
        let rows = chunk.len();
        let states = self.states.as_mut().expect("states were created");
        for (call, column) in self.calls.iter().zip(states.iter_mut()) {
            if !call.handle.same_installed_owner(column.handle()) {
                return Err(ConstructionFailure::InvalidSource(
                    "writer final installed state owner changed".into(),
                )
                .into());
            }
            let values = call.input.values(chunk)?;
            // A NULL channel carries no state of this call on that row.
            let selected = (0..rows)
                .filter(|row| !values.is_null(*row))
                .collect::<Vec<_>>();
            if selected.is_empty() {
                continue;
            }
            let groups = selected.iter().map(|row| mapping[*row]).collect::<Vec<_>>();
            let selection =
                Selection::try_sparse(rows, &selected).map_err(ExecutionFailure::from_domain)?;
            let input = SelectedAggregateMergeInput::try_new(
                call.contract.as_ref(),
                selection,
                EvaluatedArgument::Column(values),
                &self.control,
            )?;
            let mut frame = column.prepare_merge_batch_evaluation(&groups, input, &self.control)?;
            frame.run(&self.control)?;
        }
        Ok(())
    }

    /// Every target group's final values, in ascending target order.
    fn build_output(&mut self) -> ExecutionResult<Option<Chunk>> {
        let count = self.groups.len();
        if count == 0 {
            return Ok(None);
        }
        let output = self
            .output
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let owner = self.control.construction_owner(output.as_ref())?;
        owner.request(Layout::array::<i32>(count).map_err(|_| {
            ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?)?;
        let mut targets = Vec::new();
        targets.try_reserve_exact(count).map_err(|_| {
            ConstructionFailure::Control(
                novarocks_scalar_types::CompileControlError::ResourceExhausted,
            )
        })?;
        // Group indices are temporary; their real allocator releases them after
        // emit, independently of the returned target array's late lifetime.

        let allocator =
            crate::exec::hash_table::allocation::AggregateAllocator(self.control.state_host());
        let mut indices = crate::exec::hash_table::allocation::AggregateVec::new_in(allocator);
        indices
            .try_reserve_exact(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for (target, group) in &self.groups {
            let target = novarocks_connector_types::WriteTargetOrdinal::try_new(*target)
                .map_err(ExecutionFailure::from_domain)?;
            targets.push(target_ordinal_to_wire(target));
            indices.push(*group);
            statistics_work(owner.as_ref(), 1)?;
        }
        self.control.checkpoint(0)?;
        owner.request(
            novarocks_scalar_types::owned_resources::layout::arc_layout(
                Layout::new::<Int32Array>(),
            )
            .map_err(ConstructionFailure::Resource)?,
        )?;
        owner.request(
            Layout::array::<ArrayRef>(self.calls.len() + 1).map_err(|_| {
                ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
            })?,
        )?;
        let mut columns = Vec::new();
        columns
            .try_reserve_exact(self.calls.len() + 1)
            .map_err(|_| {
                ConstructionFailure::Control(
                    novarocks_scalar_types::CompileControlError::ResourceExhausted,
                )
            })?;
        columns.push(Arc::new(Int32Array::from(targets)) as ArrayRef);
        let states = self.states.as_ref().expect("a group created the states");
        for column in states {
            columns.push(column.emit_evaluation(&indices, count, &self.control)?);
        }
        let output = Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            Arc::clone(output),
            columns,
            count,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )?;
        Ok(Some(output))
    }
}

impl OperatorLifecycle for WriterFinalAggregationOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.control.bind_construction_factory(factory.clone());
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        let factory = self
            .construction
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let owner = match (&self.output_layout, &self.input_schema) {
            (Some(layout), None) => factory.begin_compiled_layout_construction(layout)?,
            (None, Some(schema)) => factory.begin_typed_construction(schema)?,
            _ => {
                return Err(ConstructionFailure::InvalidSource(
                    "writer final source owner is ambiguous".into(),
                )
                .into());
            }
        };
        if let Some(input) = &self.input_schema {
            let grouping = self.grouping.binding(input).ok_or_else(|| {
                ConstructionFailure::InvalidSource("writer final grouping source is absent".into())
            })?;
            if grouping.typed_binding().value_type().kind()
                != &novarocks_scalar_types::ValueKind::Scalar(DataType::Int32)
            {
                return Err(ConstructionFailure::InvalidSource(
                    "writer final grouping source is not declared Int32".into(),
                )
                .into());
            }
            for call in self.calls.iter() {
                statistics_work(owner.as_ref(), 1)?;
                if call.contract.phase() != AggregateKernelPhase::Final {
                    return Err(ConstructionFailure::InvalidSource(
                        "writer final phase changed".into(),
                    )
                    .into());
                }
                let source = call.input.binding(input).ok_or_else(|| {
                    ConstructionFailure::InvalidSource("writer final state input is absent".into())
                })?;
                let actual = novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                    source.typed_binding().clone(),
                )
                .map_err(|_| {
                    ConstructionFailure::InvalidSource(
                        "writer final state binding is invalid".into(),
                    )
                })?;
                let expected = call.contract.intermediate_type();
                if !writer_binding_matches(expected, &actual, owner.as_ref())? || !actual.nullable()
                {
                    return Err(ConstructionFailure::InvalidSource(
                        "writer final state differs from its complete prepared declaration".into(),
                    )
                    .into());
                }
            }
        }
        self.output = Some(final_statistics_schema(
            self.calls.iter(),
            self.output_slots.iter(),
            owner.as_ref(),
        )?);
        Ok(())
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.states = None;
        self.groups.clear();
        Ok(())
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.begin_exit()
    }
    fn cancel(&mut self) {
        self.states = None;
        self.groups.clear();
    }
}

impl InputEncodingPolicy for WriterFinalAggregationOperator {}
impl TransformKernel for WriterFinalAggregationOperator {
    fn apply(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let chunk = input.into_uncovered_chunk()?;
        self.output
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
        if !chunk.is_empty() {
            self.consume(&chunk)?;
        }
        Ok(StepResult::new(None, NextStep::NeedInput, rows))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.output
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let output = self.build_output()?;
        self.states = None;
        self.groups.clear();
        Ok(StepResult::new(output, NextStep::Finished, 0))
    }
}

fn grouped_arc<T>(owner: &dyn InputConstructionOwner) -> ExecutionResult<()> {
    owner.request(
        novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<T>())
            .map_err(ConstructionFailure::Resource)?,
    )?;
    Ok(())
}
fn statistics_copy_failure(
    failure: novarocks_functions::selected_copy::CopyConstructionError<
        crate::exec::pipeline::operator::input_construction::ConstructionFailure,
    >,
) -> crate::runtime::task::ExecutionFailure {
    use crate::exec::pipeline::operator::input_construction::ConstructionFailure;
    use novarocks_functions::selected_copy::CopyConstructionError;
    match failure {
        CopyConstructionError::Creator(cause) => cause.into(),
        CopyConstructionError::Resource(cause) => ConstructionFailure::Resource(cause).into(),
        CopyConstructionError::Copy(cause) => cause.into_kernel().into(),
    }
}

pub(crate) fn grouped_null_array(
    layout: &novarocks_scalar_types::ValueLayout,
    rows: usize,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<ArrayRef> {
    let mut request = |layout| owner.request(layout);
    let mut opaque = |bytes| owner.observe_opaque_upper_bound(bytes);
    let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
        owner.storage_lifetime(),
        &mut request,
        &mut opaque,
    );
    novarocks_functions::selected_copy::preflight_null_structure_construction(
        layout,
        rows,
        &mut creation,
        control,
    )
    .map_err(statistics_copy_failure)?;
    control.checkpoint(0)?;
    let output = new_null_array(layout.data_type(), rows);
    control.checkpoint(0)?;
    Ok(output)
}

/// Emits one row per target. Slices borrow the original final arrays.
struct WriterStatisticsRows {
    final_chunk: Chunk,
    root_schema: ChunkSchemaRef,
    targets: Vec<u32>,
    positions: Arc<BTreeMap<u32, Vec<usize>>>,
    next: usize,
    factory: Arc<dyn InputConstructionFactory>,
    control: RuntimeKernelControl,
    _storage: ValueTypeStorageLifetime,
}
impl StatisticsRowsKernel for WriterStatisticsRows {
    fn visit_targets(
        &self,
        visit: &mut dyn FnMut(u32) -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        for &target in &self.targets {
            visit(target)?;
        }
        Ok(())
    }
}
impl SourceKernel for WriterStatisticsRows {
    fn poll_output(&mut self, _ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let row = self.next;
        let Some(target) = self.targets.get(row) else {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        };
        let positions = &self.positions[target];
        let owner = self.factory.begin_typed_construction(&self.root_schema)?;
        let slots = self.root_schema.slots();
        owner.request(
            Layout::array::<ArrayRef>(slots.len()).map_err(|_| KernelFailure::ResourceExhausted)?,
        )?;
        let mut columns = Vec::<ArrayRef>::new();
        columns
            .try_reserve_exact(slots.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        grouped_arc::<arrow::array::Int8Array>(owner.as_ref())?;
        owner.request(Layout::new::<i8>())?;
        let kind = novarocks_connector_api::connector::write_stack::RootRowKind::ArtifactDraft;
        columns.push(Arc::new(arrow::array::Int8Array::from(vec![
            kind.to_wire(),
        ])));
        grouped_arc::<Int32Array>(owner.as_ref())?;
        columns.push(self.final_chunk.columns()[0].slice(row, 1));
        let null = |index: usize| {
            grouped_null_array(
                slots[index].typed_binding().layout(),
                1,
                owner.as_ref(),
                &self.control,
            )
        };
        for index in 2..8 {
            columns.push(null(index)?);
        }
        for (ordinal, &position) in positions.iter().enumerate() {
            self.control.checkpoint(1)?;
            let value = &self.final_chunk.columns()[position];
            if value.is_null(row) {
                return Err(failure::contract(format_args!(
                    "statistics target {target} has NULL output at ordinal {ordinal}"
                )));
            }
            grouped_arc::<arrow::array::BinaryArray>(owner.as_ref())?;
            columns.push(value.slice(row, 1));
        }
        if columns.len() < slots.len() {
            let padding = null(columns.len())?;
            while columns.len() < slots.len() {
                self.control.checkpoint(1)?;
                columns.push(Arc::clone(&padding));
            }
        }
        let storage = self
            .final_chunk
            .source_storage_lifetime_observed::<ConstructionFailure>(
                owner.storage_lifetime(),
                |layout| owner.request(layout),
            )?;
        let output = Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            Arc::clone(&self.root_schema),
            columns,
            1,
            storage,
            |step| owner.observe(0, &[], step),
        )?;
        self.next += 1;
        let next = if self.next == self.targets.len() {
            NextStep::Finished
        } else {
            NextStep::Runnable
        };
        Ok(StepResult::new(Some(output), next, 0))
    }
}
impl OperatorLifecycle for WriterStatisticsRows {
    fn name(&self) -> &str {
        "WRITER_STATISTICS_ROWS"
    }
}

#[cfg(test)]
mod tests;
