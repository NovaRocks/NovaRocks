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

//! Unordered partition numbering. Each driver owns its counters. The exchange
//! can use a subset of P, so equality always compares the complete encoded P.
use std::{
    hash::{BuildHasher, RandomState},
    num::NonZeroU64,
    sync::Arc,
};

use arrow::array::{ArrayRef, Int64Array};
use hashbrown::HashMap;
use novarocks_functions::{EvaluationCheckpoints, KernelFailure};
use novarocks_local_program::{
    AnalyticOutputColumn, LocalProgram, LocalRowNumber, ProgramNodeId, StaticLayout,
};

use super::{
    compiled_expression::RuntimeKernelControl,
    data_stream_sink::take_partition_rows_created,
    project_processor::project_reserve,
    sort::keys::{OrderKey, write_row},
};
use crate::exec::{
    chunk::{Chunk, ChunkSchemaRef},
    fragment::error::{FragmentBindingErrorKind, program_binding_failure},
    hash_table::allocation::{AggregateAllocator, AggregateVec},
    pipeline::{
        driver_step::DriverStep,
        input::PreparedInput,
        operator::{
            ConstructionFailure, ExitReason, InputConstructionFactory, InputEncodingPolicy,
            Operator, OperatorLifecycle,
        },
        operator_factory::OperatorFactory,
        shape::{Transform, TransformKernel},
        step::{NextStep, StepResult},
    },
};
use crate::runtime::{
    runtime_state::{RuntimeErrorState, RuntimeState},
    task::ExecutionResult,
};

struct Counters<S = RandomState> {
    counts: HashMap<AggregateVec<u8>, i64, S, AggregateAllocator>,
    scratch: AggregateVec<u8>,
    limit: Option<NonZeroU64>,
}

impl<S: BuildHasher> Counters<S> {
    fn new(allocator: AggregateAllocator, hasher: S, limit: Option<NonZeroU64>) -> Self {
        Self {
            counts: HashMap::with_hasher_in(hasher, allocator.clone()),
            scratch: AggregateVec::new_in(allocator),
            limit,
        }
    }

    fn increment(&mut self) -> ExecutionResult<Option<i64>> {
        if let Some(count) = self.counts.get_mut(&self.scratch) {
            if self.limit.is_some_and(|k| *count as u64 >= k.get()) {
                return Ok(None);
            }
            *count = count
                .checked_add(1)
                .ok_or(KernelFailure::ResourceExhausted)?;
            return Ok(Some(*count));
        }
        self.counts
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        let next = AggregateVec::new_in(self.scratch.allocator().clone());
        self.counts
            .insert(std::mem::replace(&mut self.scratch, next), 1);
        Ok(Some(1))
    }

    fn number(
        &mut self,
        keys: &[OrderKey],
        input: &Chunk,
        control: &RuntimeKernelControl,
        selected: &mut AggregateVec<u32>,
        numbers: &mut Vec<i64>,
    ) -> ExecutionResult<()> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let mut bound = AggregateVec::new_in(self.scratch.allocator().clone());
        bound
            .try_reserve_exact(keys.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for key in keys {
            bound.push(key.bind(input.columns(), &mut work)?);
        }
        if self.limit.is_some() {
            selected
                .try_reserve_exact(input.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
        }
        for row in 0..input.len() {
            work.step()?;
            self.scratch.clear();
            write_row(&bound, row, &mut self.scratch, &mut work)?;
            if let Some(n) = self.increment()? {
                numbers.push(n);
                if self.limit.is_some() {
                    selected
                        .push(u32::try_from(row).map_err(|_| KernelFailure::ResourceExhausted)?);
                }
            }
        }
        work.finish()?;
        Ok(())
    }
}

struct Binding {
    layout: StaticLayout,
    keys: Vec<OrderKey>,
    // The generated BIGINT can be interleaved with retained input columns.
    output: Vec<Option<usize>>,
    limit: Option<NonZeroU64>,
}

pub(crate) struct RowNumberOperatorFactory {
    binding: Arc<Binding>,
    node: ProgramNodeId,
    error: Arc<RuntimeErrorState>,
}

impl RowNumberOperatorFactory {
    pub(crate) fn try_new(
        program: &LocalProgram,
        node: ProgramNodeId,
        input: ProgramNodeId,
        spec: &LocalRowNumber,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let nodes = program.graph().nodes();
        let slots = nodes[input.index()].output_layout().slots();
        let keys = spec
            .partition_exprs
            .iter()
            .map(|key| OrderKey::direct(program, key, &error))
            .collect::<ExecutionResult<Vec<_>>>()?;
        let mut output = Vec::with_capacity(spec.output_columns.len());
        for column in &spec.output_columns {
            output.push(match column {
                AnalyticOutputColumn::InputSlotId(slot) => {
                    Some(slots.iter().position(|s| s == slot).ok_or_else(|| {
                        program_binding_failure(
                            FragmentBindingErrorKind::MissingAssignment,
                            format!("RowNumber input lacks slot {}", slot.as_u32()),
                        )
                    })?)
                }
                AnalyticOutputColumn::Window(0) => None,
                AnalyticOutputColumn::Window(_) => {
                    return Err(program_binding_failure(
                        FragmentBindingErrorKind::InvalidAssignment,
                        "RowNumber references an absent call",
                    ));
                }
            });
        }
        Ok(Self {
            binding: Arc::new(Binding {
                layout: nodes[node.index()].output_layout().clone(),
                keys,
                output,
                limit: spec.limit,
            }),
            node,
            error,
        })
    }
}

impl OperatorFactory for RowNumberOperatorFactory {
    fn name(&self) -> &str {
        "ROW_NUMBER"
    }
    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        let control =
            RuntimeKernelControl::new(Arc::clone(&self.error)).at_expression_node(self.node);
        Box::new(Transform::hydrating(RowNumberOperator {
            binding: Arc::clone(&self.binding),
            control,
            output: None,
            counters: None,
            pending: None,
        }))
    }
}

struct RowNumberOperator {
    binding: Arc<Binding>,
    control: RuntimeKernelControl,
    output: Option<ChunkSchemaRef>,
    counters: Option<Counters>,
    pending: Option<(Chunk, usize)>,
}

impl OperatorLifecycle for RowNumberOperator {
    fn name(&self) -> &str {
        "ROW_NUMBER"
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.control.bind_construction_factory(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        self.output = Some(
            self.control
                .construction_factory()?
                .create_compiled_chunk_schema(&self.binding.layout)?,
        );
        Ok(())
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }
    fn begin_exit(&mut self, _: ExitReason) -> ExecutionResult<()> {
        self.counters = None;
        self.pending = None;
        Ok(())
    }
}

impl InputEncodingPolicy for RowNumberOperator {}

impl RowNumberOperator {
    fn advance(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        ctx.checkpoint()?;
        let (source, offset) = self.pending.as_mut().ok_or_else(|| {
            ConstructionFailure::InvalidSource("RowNumber has no pending input".into())
        })?;
        let rows = (source.len() - *offset).min(ctx.pages().rows());
        if rows == 0 {
            self.pending = None;
            return Ok(StepResult::new(None, NextStep::NeedInput, 0));
        }
        let factory = self.control.construction_factory()?;
        let output = self
            .output
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let page = if rows == source.len() {
            source.clone()
        } else {
            let owner = factory.begin_input_construction(source)?;
            source.slice_typed_observed::<ConstructionFailure, _>(
                *offset,
                rows,
                owner.storage_lifetime(),
                |step| owner.observe(0, &[], step),
            )?
        };
        let allocator = AggregateAllocator(self.control.state_host());
        let counters = self.counters.get_or_insert_with(|| {
            Counters::new(allocator.clone(), RandomState::new(), self.binding.limit)
        });
        let owner = factory.begin_typed_construction(output)?;
        let mut numbers = project_reserve(rows, owner.as_ref())?;
        let mut selected = AggregateVec::new_in(allocator);
        counters
            .number(
                &self.binding.keys,
                &page,
                &self.control,
                &mut selected,
                &mut numbers,
            )
            .map_err(|failure| self.control.project_required_failure(failure))?;
        let result = if numbers.is_empty() {
            None
        } else {
            let len = numbers.len();
            let payload = if len == rows {
                page
            } else {
                take_partition_rows_created(&page, &selected, factory, &|| ctx.checkpoint())?
            };
            let numbers = Arc::new(Int64Array::from(numbers)) as ArrayRef;
            let mut columns = project_reserve(self.binding.output.len(), owner.as_ref())?;
            for ordinal in &self.binding.output {
                columns.push(Arc::clone(match ordinal {
                    Some(i) => &payload.columns()[*i],
                    None => &numbers,
                }));
            }
            let storage = payload.source_storage_lifetime_observed::<ConstructionFailure>(
                owner.storage_lifetime(),
                |layout| owner.request(layout),
            )?;
            let inputs = payload.chunk_schema().slots();
            let transferred = &self.binding.output;
            Some(Chunk::try_new_typed_with_transferred_columns_observed::<
                ConstructionFailure,
                _,
            >(
                Arc::clone(output),
                columns,
                len,
                storage,
                |index| transferred[index].and_then(|input| inputs.get(input)),
                |step| owner.observe(0, &[], step),
            )?)
        };
        // Delivery moves the page to the driver. A blocked consumer will
        // resume with the unvisited tail, including after an all-rejected page.
        ctx.checkpoint()?;
        *offset += rows;
        let next = if *offset == source.len() {
            self.pending = None;
            NextStep::NeedInput
        } else {
            NextStep::Runnable
        };
        Ok(StepResult::new(result, next, rows as u64))
    }
}

impl TransformKernel for RowNumberOperator {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.pending = Some((input.into_chunk(), 0));
        self.advance(ctx)
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.advance(ctx)
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.counters = None;
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}

#[cfg(test)]
mod tests;
