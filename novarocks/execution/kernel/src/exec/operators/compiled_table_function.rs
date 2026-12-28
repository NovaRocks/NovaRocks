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

//! Compiled TableFunction: every input row is one parent of one exact table
//! call, and the output is the relation it produces joined to that parent.
//!
//! The argument Project supplies one dense column per parameter. Each
//! invocation owns its lengths and position until the last parent is drained.
//! The host selects a page in parent order, including empty LEFT parents,
//! before expanding the relation and gathering the repeated outer columns.

use crate::exec::chunk::output_batch::{OutputExtent, fixed_width, output_row_bytes};
use crate::exec::fragment::error::{
    FragmentBindingErrorKind as PlanBindingKind, program_binding_failure,
};
use crate::exec::pipeline::operator::OperatorLifecycle;
#[path = "compiled_table_failure.rs"]
mod failure;
use failure::{CompiledTableFailure, CompiledTableFailureKind};
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Builder, UInt64Array};
use arrow::compute::take;
use arrow::datatypes::DataType;
use arrow::datatypes::SchemaRef;
use novarocks_functions::KernelEvaluationControl;
use novarocks_functions::{ExpansionRange, PreparedTableKernel, TableExpansion};
use novarocks_local_program::SlotId;
use novarocks_local_program::{
    LocalProgram, ProgramCallSite, ProgramNodeId, ProgramNodeKind, ProgramStateTemplate,
    TableFunctionOutputSlot,
};
use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;
use std::alloc::Layout;

use super::compiled_expression::RuntimeKernelControl;
use crate::exec::chunk::{Chunk, ChunkSchemaRef};
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory, InputEncodingPolicy, Operator,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::PreparedInput,
    shape::{Transform, TransformKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

/// The producer of one output channel, in output order.
#[derive(Clone, Copy, Debug)]
enum Producer {
    /// An outer pass-through channel at this input ordinal.
    Outer(usize),
    /// This produced relation column.
    Result(usize),
    Ordinality,
}

pub struct TableFunctionOperatorFactory {
    name: String,
    node: usize,
    kernel: Arc<dyn PreparedTableKernel>,
    /// The frozen input port; channels are read by position.
    input: SchemaRef,
    input_layout: novarocks_local_program::StaticLayout,
    params: Arc<[usize]>,
    producers: Arc<[Producer]>,
    left_outer: bool,
    output_layout: novarocks_local_program::StaticLayout,
    error: Arc<RuntimeErrorState>,
}

impl TableFunctionOperatorFactory {
    pub(crate) fn try_new(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let at = node.index();
        let nodes = program.graph().nodes();
        let graph_node = nodes.get(at).ok_or_else(|| {
            program_binding_failure(
                PlanBindingKind::MissingAssignment,
                format!("compiled TableFunction node {at} is absent"),
            )
        })?;
        let ProgramNodeKind::TableFunction {
            input,
            param_slots,
            outer_slots,
            fn_result_slots,
            fn_result_required,
            is_left_join,
            output_slot_sources,
            ..
        } = graph_node.kind()
        else {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled local node {at} is not a TableFunction"),
            ));
        };
        let invalid = |what: String| {
            program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled TableFunction at local node {at} {what}"),
            )
        };
        if !*fn_result_required {
            return Err(invalid(
                "with optional function results is not executable yet".to_string(),
            ));
        }
        let Some(ProgramStateTemplate::TableExpansion { kernel, .. }) =
            program.state_template(ProgramCallSite::Table { node })
        else {
            return Err(invalid("has no prepared table expansion".to_string()));
        };
        let kernel = Arc::clone(kernel);
        let contract = Arc::clone(kernel.contract());
        let argument_types = contract.argument_types().collect::<Vec<_>>();
        let result_types = contract.result_types();
        if param_slots.len() != argument_types.len() || fn_result_slots.len() != result_types.len()
        {
            return Err(invalid(format!(
                "has {} parameters and {} results for a call of {} arguments and {} results",
                param_slots.len(),
                fn_result_slots.len(),
                argument_types.len(),
                result_types.len()
            )));
        }
        let input_layout = nodes
            .get(input.index())
            .ok_or_else(|| invalid("has no input".to_string()))?
            .output_layout();
        let layout = graph_node.output_layout();
        let input_ordinal = |slot: SlotId| {
            input_layout
                .slots()
                .iter()
                .position(|candidate| *candidate == slot)
                .ok_or_else(|| invalid(format!("reads slot {slot} outside its input")))
        };
        let input_type = |ordinal: usize| input_layout.schema().field(ordinal).data_type();
        let mut params = Vec::with_capacity(param_slots.len());
        for (slot, expected) in param_slots.iter().zip(&argument_types) {
            let ordinal = input_ordinal(*slot)?;
            if input_layout.is_typed()
                && input_layout.value_binding_at(ordinal) != Some(expected.typed_binding())
            {
                return Err(invalid(format!(
                    "parameter slot {slot} differs from its complete frozen binding"
                )));
            }
            if input_type(ordinal) != expected.data_type() {
                return Err(invalid(format!(
                    "parameter slot {slot} has type {:?}, not {:?}",
                    input_type(ordinal),
                    expected.data_type()
                )));
            }
            params.push(ordinal);
        }
        if output_slot_sources.len() != layout.slots().len() {
            return Err(invalid(
                "has an output source count different from its layout".to_string(),
            ));
        }
        let mut producers = Vec::with_capacity(output_slot_sources.len());
        for (ordinal, source) in output_slot_sources.iter().enumerate() {
            let output_type = layout.schema().field(ordinal).data_type();
            let (producer, source_type) = match source {
                TableFunctionOutputSlot::Ordinality => {
                    if ordinal + 1 != output_slot_sources.len()
                        || output_type != &DataType::Int64
                        || !layout.schema().field(ordinal).is_nullable()
                    {
                        return Err(invalid(
                            "ordinality must be the last nullable BIGINT".into(),
                        ));
                    }
                    (Producer::Ordinality, &DataType::Int64)
                }
                TableFunctionOutputSlot::Outer { slot } => {
                    if !outer_slots.contains(slot) {
                        return Err(invalid(format!(
                            "passes through slot {slot} that is not an outer slot"
                        )));
                    }
                    let input = input_ordinal(*slot)?;
                    (Producer::Outer(input), input_type(input))
                }
                TableFunctionOutputSlot::Result { index } => {
                    let result = result_types.get(*index).ok_or_else(|| {
                        invalid(format!("publishes result {index} outside its relation"))
                    })?;
                    (Producer::Result(*index), result.data_type())
                }
            };
            if source_type != output_type {
                return Err(invalid(format!(
                    "output channel {ordinal} has type {output_type:?}, not {source_type:?}"
                )));
            }
            if layout.is_typed() {
                let target = layout
                    .value_binding_at(ordinal)
                    .ok_or_else(|| invalid("has an output without a complete binding".into()))?;
                let source = match producer {
                    Producer::Outer(input) => {
                        input_layout.value_binding_at(input).ok_or_else(|| {
                            invalid("has an outer input without a complete binding".into())
                        })?
                    }
                    Producer::Result(index) => result_types[index].typed_binding(),
                    Producer::Ordinality => target,
                };
                if (source.nullable() && !target.nullable())
                    || !source
                        .borrowed()
                        .same_physical_binding_ignoring_root_nullability_observed(
                            target.borrowed(),
                            || Ok::<(), crate::runtime::task::ExecutionFailure>(()),
                        )?
                {
                    return Err(invalid(format!(
                        "output channel {ordinal} differs from its complete source binding"
                    )));
                }
            } else if input_layout.is_typed() {
                return Err(invalid("is missing its complete output bindings".into()));
            }
            producers.push(producer);
        }
        let output_layout = layout.clone();
        Ok(Self {
            name: format!("COMPILED_TABLE_FUNCTION (node={at})"),
            node: at,
            kernel,
            input: input_layout.schema().clone(),
            input_layout: input_layout.clone(),
            params: Arc::from(params),
            producers: Arc::from(producers),
            left_outer: *is_left_join,
            output_layout,
            error,
        })
    }
}

impl OperatorFactory for TableFunctionOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(TableFunctionOperator {
            name: self.name.clone(),
            node: self.node,
            kernel: Arc::clone(&self.kernel),
            input_schema: Arc::clone(&self.input),
            input_layout: self.input_layout.clone(),
            params: Arc::clone(&self.params),
            producers: Arc::clone(&self.producers),
            left_outer: self.left_outer,
            output_layout: self.output_layout.clone(),
            output: None,
            construction: None,
            control: RuntimeKernelControl::new(Arc::clone(&self.error)),
            progress: None,
            failed: false,
        }))
    }
}

struct TableFunctionOperator {
    name: String,
    node: usize,
    kernel: Arc<dyn PreparedTableKernel>,
    input_schema: SchemaRef,
    input_layout: novarocks_local_program::StaticLayout,
    params: Arc<[usize]>,
    producers: Arc<[Producer]>,
    left_outer: bool,
    output_layout: novarocks_local_program::StaticLayout,
    output: Option<ChunkSchemaRef>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    control: RuntimeKernelControl,
    progress: Option<ExpansionProgress>,
    failed: bool,
}

// Design: ADR-0428 (docs/adr/ADR-0428-own-ordinality-in-the-expansion-host.md)
/// Ranges selected so far survive a work-page yield without copying data.
struct ExpansionProgress {
    input: Chunk,
    expansion: TableExpansion,
    parent: usize,
    offset: usize,
    ranges: Vec<ExpansionRange>,
    extent: OutputExtent,
}

impl TableFunctionOperator {
    fn alive(&self) -> ExecutionResult<()> {
        if self.failed {
            Err(self.failure(CompiledTableFailureKind::AlreadyFailed))
        } else {
            Ok(())
        }
    }
    fn prepared_output(&self) -> ExecutionResult<&ChunkSchemaRef> {
        self.output
            .as_ref()
            .ok_or_else(|| ConstructionFailure::MissingOwner.into())
    }
    fn failure(&self, reason: CompiledTableFailureKind) -> ExecutionFailure {
        CompiledTableFailure {
            node: self.node,
            reason,
        }
        .into()
    }

    fn advance(
        &self,
        progress: &mut ExpansionProgress,
        ctx: &mut DriverStep<'_>,
    ) -> ExecutionResult<Option<Chunk>> {
        let pages = ctx.pages();
        while let Some(&length) = progress.expansion.lengths().get(progress.parent) {
            if ctx.step_work().take(pages.rows(), 1) == 0 {
                return Ok(None);
            }
            let remaining = length.max(usize::from(self.left_outer)) - progress.offset;
            if remaining > 0 {
                // Count the full relation, even when the consumer projects
                // just the position. A byte per nullable cell bounds validity.
                let mut bytes = 0u128;
                let mut variable = false;
                for producer in self.producers.iter() {
                    match producer {
                        Producer::Outer(input) => {
                            let column = &progress.input.columns()[*input];
                            bytes = bytes.saturating_add(output_row_bytes(
                                column,
                                self.input_schema.field(*input).data_type(),
                                progress.parent,
                                &self.control,
                            )?);
                        }
                        Producer::Result(index) => {
                            let ty = &self.kernel.contract().result_types()[*index];
                            bytes += u128::from(ty.nullable() || self.left_outer);
                            match fixed_width(ty.data_type())? {
                                Some(width) => bytes += width as u128,
                                None => variable = true,
                            }
                        }
                        Producer::Ordinality => bytes += 9,
                    }
                }
                let len = if variable {
                    let mut len = 0;
                    while len < remaining && progress.extent.rows < pages.rows() {
                        let mut row_bytes = bytes;
                        for (index, ty) in self.kernel.contract().result_types().iter().enumerate()
                        {
                            if fixed_width(ty.data_type())?.is_some() {
                                continue;
                            }
                            let size = match progress.expansion.source(
                                index,
                                progress.parent,
                                progress.offset + len,
                            )? {
                                Some((array, row)) => {
                                    output_row_bytes(array, ty.data_type(), row, &self.control)?
                                }
                                None => 0,
                            };
                            row_bytes = row_bytes.saturating_add(size);
                        }
                        if !progress.extent.try_push(row_bytes, pages.output_policy()) {
                            break;
                        }
                        len += 1;
                    }
                    len
                } else {
                    progress
                        .extent
                        .push_repeated(bytes, remaining, pages.output_policy())
                };
                if len > 0 {
                    progress.ranges.push(ExpansionRange {
                        parent: progress.parent,
                        start: progress.offset,
                        len,
                    });
                    progress.offset += len;
                }
                if len < remaining {
                    break;
                }
            }
            progress.parent += 1;
            progress.offset = 0;
            if progress.extent.rows == pages.rows() {
                break;
            }
        }
        let rows = progress.extent.rows;
        if rows == 0 {
            return Ok(None);
        }
        let relation = progress.expansion.expand(&progress.ranges, &self.control)?;
        let mut parents = Vec::with_capacity(rows);
        for range in &progress.ranges {
            parents.extend(std::iter::repeat_n(range.parent as u64, range.len));
        }
        progress.extent = OutputExtent::default();
        let outer = UInt64Array::from(parents);
        let output = self.prepared_output()?;
        let factory = self
            .construction
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let owner = factory.begin_typed_construction(output)?;
        owner.observe(
            0,
            &[],
            crate::exec::chunk::ArrayNormalizationStep::CreateChunkColumns {
                channels: self.producers.len(),
            },
        )?;
        let mut columns = Vec::with_capacity(self.producers.len());
        for producer in self.producers.iter() {
            let column = match producer {
                Producer::Outer(input) => {
                    take(progress.input.columns()[*input].as_ref(), &outer, None).map_err(
                        |cause| {
                            self.failure(CompiledTableFailureKind::Arrow {
                                outer: *input,
                                cause,
                            })
                        },
                    )?
                }
                Producer::Result(index) => Arc::clone(&relation[*index]),
                Producer::Ordinality => {
                    let arithmetic = || ConstructionFailure::from(LayoutResourceError::Arithmetic);
                    owner.request(Layout::array::<i64>(rows).map_err(|_| arithmetic())?)?;
                    owner.request(
                        Layout::array::<u8>(rows.div_ceil(8)).map_err(|_| arithmetic())?,
                    )?;
                    let mut positions = Int64Builder::with_capacity(rows);
                    for range in &progress.ranges {
                        if progress.expansion.lengths()[range.parent] == 0 {
                            // Only LEFT contributes a row for an empty parent.
                            positions.append_null();
                            continue;
                        }
                        let last = range
                            .start
                            .checked_add(range.len)
                            .and_then(|end| i64::try_from(end).ok())
                            .ok_or_else(arithmetic)?;
                        for position in (range.start as i64)..last {
                            if position % 256 == 0 {
                                self.control.checkpoint(1)?;
                            }
                            positions.append_value(position + 1);
                        }
                    }
                    Arc::new(positions.finish()) as ArrayRef
                }
            };
            columns.push(column);
        }
        progress.ranges.clear();
        // Arrow gather may reuse nested input backing. The output must retain
        // its original finite storage responsibility after the invocation ends.
        let storage = progress
            .input
            .source_storage_lifetime_observed::<ConstructionFailure>(
                owner.storage_lifetime(),
                |layout| owner.request(layout),
            )?;
        Ok(Some(Chunk::try_new_typed_with_columns_owned_observed::<
            ConstructionFailure,
            _,
        >(
            Arc::clone(output),
            columns,
            rows,
            storage,
            |step| owner.observe(0, &[], step),
        )?))
    }
}

impl OperatorLifecycle for TableFunctionOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        self.alive()?;
        if self.output.is_some() {
            return Ok(());
        }
        let result = (|| -> ExecutionResult<ChunkSchemaRef> {
            let factory = self
                .construction
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            Ok(factory.create_compiled_chunk_schema(&self.output_layout)?)
        })();
        match result {
            Ok(output) => {
                self.output = Some(output);
                Ok(())
            }
            Err(cause) => {
                self.failed = true;
                Err(cause)
            }
        }
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }
}

impl InputEncodingPolicy for TableFunctionOperator {}
impl TransformKernel for TableFunctionOperator {
    fn apply(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.alive()?;
        let chunk = input.into_chunk();
        self.prepared_output()?;
        if chunk.is_empty() {
            return Ok(StepResult::new(None, NextStep::NeedInput, 0));
        }
        if chunk.record_batch().schema().as_ref() != self.input_schema.as_ref() {
            return Err(self.failure(CompiledTableFailureKind::InputPort));
        }
        if self.input_layout.is_typed() {
            let schema = chunk.chunk_schema();
            if !schema.is_typed()
                || schema.slots().len() != self.input_layout.slots().len()
                || schema.slots().iter().enumerate().any(|(ordinal, slot)| {
                    self.input_layout.value_binding_at(ordinal) != Some(slot.typed_binding())
                })
            {
                return Err(self.failure(CompiledTableFailureKind::InputValueBindings));
            }
        }
        let arguments = self
            .params
            .iter()
            .map(|input| Arc::clone(&chunk.columns()[*input]))
            .collect();
        let expansion = TableExpansion::begin(
            Arc::clone(&self.kernel),
            chunk.len(),
            arguments,
            &self.control,
        )
        .inspect_err(|_| self.failed = true)?;
        let rows = chunk.len() as u64;
        self.progress = Some(ExpansionProgress {
            input: chunk,
            expansion,
            parent: 0,
            offset: 0,
            ranges: Vec::new(),
            extent: OutputExtent::default(),
        });
        Ok(StepResult::new(None, NextStep::Runnable, rows))
    }

    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.alive()?;
        let Some(mut progress) = self.progress.take() else {
            return Ok(StepResult::new(None, NextStep::NeedInput, 0));
        };
        let output = self
            .advance(&mut progress, ctx)
            .inspect_err(|_| self.failed = true)?;
        let next = if progress.parent == progress.expansion.lengths().len() {
            NextStep::NeedInput
        } else {
            self.progress = Some(progress);
            NextStep::Runnable
        };
        Ok(StepResult::new(output, next, 0))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.alive()?;
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}
