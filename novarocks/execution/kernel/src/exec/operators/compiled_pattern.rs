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

//! Row pattern recognition over ordered partitions.
//!
//! The input arrives colocated and ordered by the checked plan, and the
//! operator never re-sorts. It scans each partition from left to right. An
//! attempt labels one row at a time and tests that row's condition with the
//! tentative label already in place. A failed attempt restarts one row after
//! its own start, and a match restarts after its last row. Rows before the
//! current start are released, so a partition is held only while a match
//! still needs it.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, new_null_array};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use novarocks_expression::{
    CompiledExpressionInstance, EvaluationBatch, EvaluationInput, InputColumnProjection,
    RequiredExpressionRowError,
};
use novarocks_functions::control_values::assemble_indexed_values_in;
use novarocks_functions::{
    AggregateStateAllocator, EvaluationCheckpoints, RowDataError, ScalarInvocationActivation,
    ScalarInvocationScope, Selection,
};
use novarocks_local_program::{
    LocalProgram, LocalRowPattern, ProgramNodeId, ProgramRootRef, SlotId, StaticLayout,
};
use novarocks_scalar_types::{
    FunctionValueType, FunctionVolatility, RowPatternLabel, RowPatternNavigation, RowPatternRead,
    ValueTypeStorageLifetime,
};
use novarocks_value_arrays::ordered::Order;

use super::compiled_expression::{RuntimeKernelControl, instances};
use super::compiled_window::{
    history::retain_input,
    keys::{Boundary, KeyBatch, Stream},
    output_batch::{Layout, invalid_batch},
};
use super::output_batch::BatchedOutput;
use super::retained_views::{compact_growing_chunk, contains_views};
use super::sort::{creation::SortCreation, keys::OrderKey};
use crate::exec::chunk::output_batch::{OutputExtent, indexed_row_bytes};
use crate::exec::chunk::{Chunk, ChunkSchemaRef};
use crate::exec::fragment::error::{FragmentBindingErrorKind, program_binding_failure};
use crate::exec::hash_table::allocation::AggregateAllocator;
use crate::exec::pipeline::{
    driver_step::{DriverStep, WorkPages},
    input::PreparedInput,
    operator::{
        ConstructionFailure, ExitReason, InputConstructionFactory, InputEncodingPolicy, Operator,
        OperatorLifecycle,
    },
    operator_factory::OperatorFactory,
    shape::{Transform, TransformKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

/// Partition keys are only compared for equality, so any order does.
const PARTITION_ORDER: Order = Order {
    descending: false,
    nulls_first: false,
};

fn binding_failure(message: &'static str) -> ExecutionFailure {
    program_binding_failure(FragmentBindingErrorKind::InvalidAssignment, message)
}

/// One navigated input column.
struct Read {
    column: usize,
    navigation: RowPatternNavigation,
}

impl Read {
    fn bind(
        reads: &[RowPatternRead<SlotId, SlotId>],
        input: &[SlotId],
    ) -> ExecutionResult<Vec<Self>> {
        reads
            .iter()
            .map(|read| {
                Ok(Self {
                    column: input
                        .iter()
                        .position(|slot| *slot == read.source)
                        .ok_or_else(|| binding_failure("row pattern reads an absent column"))?,
                    navigation: read.navigation.clone(),
                })
            })
            .collect()
    }
}

/// The condition of one label and the only channels it reads.
struct Condition {
    root: ProgramRootRef,
    /// Ordinals into the reads, ascending.
    reads: Vec<usize>,
    projection: Arc<InputColumnProjection>,
    /// The value for a row depends on that row alone, so a run of rows can
    /// be evaluated at once. A row's error is raised only if the row is tested.
    row_local: bool,
}

struct PatternPlan {
    layout: StaticLayout,
    keys: Vec<OrderKey>,
    /// Labels in the order a match assigns them.
    sequence: Vec<RowPatternLabel>,
    /// By label. A label without a condition accepts every row.
    conditions: Vec<Option<Condition>>,
    roots: Vec<ProgramRootRef>,
    reads: Vec<Read>,
    reads_schema: SchemaRef,
    input_width: usize,
    measures: Vec<Read>,
}

pub(crate) struct RowPatternOperatorFactory {
    program: Arc<LocalProgram>,
    plan: Arc<PatternPlan>,
    node: ProgramNodeId,
    error: Arc<RuntimeErrorState>,
    prompt: bool,
}

impl RowPatternOperatorFactory {
    pub(crate) fn try_new(
        program: &Arc<LocalProgram>,
        node: ProgramNodeId,
        input: ProgramNodeId,
        spec: &LocalRowPattern,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let nodes = program.graph().nodes();
        let input = nodes[input.index()].output_layout();
        let layout = nodes[node.index()].output_layout().clone();
        let mut keys = Vec::with_capacity(spec.partition_by.len());
        for slot in &spec.partition_by {
            let ordinal = input
                .slots()
                .iter()
                .position(|candidate| candidate == slot)
                .ok_or_else(|| binding_failure("row pattern partitions by an absent column"))?;
            let ty = FunctionValueType::try_from_typed_binding(
                input
                    .value_binding(*slot)
                    .ok_or_else(|| binding_failure("row pattern key has no declared type"))?
                    .clone(),
            )
            .map_err(ExecutionFailure::from_domain)?;
            keys.push(OrderKey::new(ordinal, &ty, PARTITION_ORDER, &error)?);
        }
        let mut conditions = Vec::new();
        conditions.resize_with(spec.labels.len(), || None);
        let mut roots = Vec::with_capacity(spec.definitions.len());
        for (label, root) in &spec.definitions {
            conditions[label.index()] = Some(Condition::bind(program, *root, &spec.reads)?);
            roots.push(*root);
        }
        Ok(Self {
            program: Arc::clone(program),
            plan: Arc::new(PatternPlan {
                keys,
                sequence: spec.pattern.labels().collect(),
                conditions,
                roots,
                reads: Read::bind(&spec.reads, input.slots())?,
                reads_schema: Arc::clone(spec.reads_layout.schema()),
                input_width: input.slots().len(),
                measures: Read::bind(&spec.measures, input.slots())?,
                layout,
            }),
            node,
            error,
            prompt: false,
        })
    }

    pub(crate) fn with_prompt(mut self, prompt: bool) -> Self {
        self.prompt = prompt;
        self
    }
}

impl Condition {
    fn bind(
        program: &LocalProgram,
        site: ProgramRootRef,
        reads: &[RowPatternRead<SlotId, SlotId>],
    ) -> ExecutionResult<Self> {
        let absent = || binding_failure("row pattern condition is absent");
        let unit = program.unit(site.unit).ok_or_else(absent)?;
        let root = unit.root(site.root).ok_or_else(absent)?;
        let mut ordinals: Vec<usize> = unit
            .root_inputs(site.root)
            .map(|input| input.ordinal as usize)
            .collect();
        ordinals.sort_unstable();
        ordinals.dedup();
        let summary = unit.effects().get(&root.use_id).ok_or_else(absent)?;
        let effects = summary
            .for_use(summary.context())
            .map_err(ExecutionFailure::from_domain)?;
        let mut row_local = effects.value_stability != FunctionVolatility::Volatile
            && !effects.may_raise_invocation_data
            && !effects.has_instance_state
            && effects.observable_effects.is_empty();
        for ordinal in &ordinals {
            row_local &= reads
                .get(*ordinal)
                .ok_or_else(|| binding_failure("row pattern condition reads an absent channel"))?
                .navigation
                .is_current();
        }
        Ok(Self {
            root: site,
            projection: Arc::new(InputColumnProjection::from_owned(
                ordinals.clone(),
                ValueTypeStorageLifetime::pure(),
            )),
            reads: ordinals,
            row_local,
        })
    }
}

impl OperatorFactory for RowPatternOperatorFactory {
    fn name(&self) -> &str {
        "ROW_PATTERN"
    }
    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        let mut blocks = Vec::new();
        blocks.resize_with(self.plan.conditions.len(), || None);
        Box::new(Transform::hydrating(RowPatternOperator {
            program: Arc::clone(&self.program),
            plan: Arc::clone(&self.plan),
            control: RuntimeKernelControl::new(Arc::clone(&self.error))
                .at_expression_node(self.node),
            output: None,
            instances: None,
            blocks,
            stream: Stream::default(),
            rows: Rows::default(),
            scan: Scan::default(),
            page: None,
            batch: BatchedOutput::new(self.prompt),
        }))
    }
}

struct Segment {
    start: usize,
    chunk: Chunk,
}

/// Retained input, addressed by its position in the whole input.
#[derive(Default)]
struct Rows {
    segments: VecDeque<Segment>,
    end: usize,
}

impl Rows {
    fn push(&mut self, chunk: Chunk) {
        if chunk.is_empty() {
            return;
        }
        let start = self.end;
        self.end += chunk.len();
        self.segments.push_back(Segment { start, chunk });
    }

    fn locate(&self, position: usize) -> ExecutionResult<(&Segment, usize)> {
        let index = self
            .segments
            .partition_point(|segment| segment.start + segment.chunk.len() <= position);
        self.segments
            .get(index)
            .filter(|segment| segment.start <= position)
            .map(|segment| (segment, position - segment.start))
            .ok_or_else(|| invalid_batch("row pattern position was released").into())
    }

    fn release(&mut self, before: usize) {
        while self
            .segments
            .front()
            .is_some_and(|segment| segment.start + segment.chunk.len() <= before)
        {
            self.segments.pop_front();
        }
    }
}

/// The scan of the current partition. Every bound is an input position.
#[derive(Default)]
struct Scan {
    /// First row of the partition.
    partition: usize,
    /// End of the rows known to belong to the partition.
    admitted: usize,
    /// No further row belongs to the partition.
    closed: bool,
    /// The input has ended.
    ended: bool,
    /// First row of the current attempt.
    start: usize,
    /// Labels of the attempt's rows, from its first row on.
    labels: Vec<RowPatternLabel>,
    /// The labels form a match that has not reached the output yet.
    matched: bool,
}

impl Scan {
    /// The last matched row a navigation selects.
    fn resolve(&self, navigation: &RowPatternNavigation) -> Option<usize> {
        let index = if navigation.is_current() {
            self.labels.len().checked_sub(1)?
        } else {
            self.labels
                .iter()
                .rposition(|label| navigation.labels.contains(label))?
        };
        Some(self.start + index)
    }

    fn restart(&mut self, start: usize) {
        self.start = start;
        self.labels.clear();
        self.matched = false;
    }

    fn drained(&self, rows: &Rows) -> bool {
        self.ended && self.start == rows.end
    }
}

/// Truth of a row-local condition for a run of rows.
struct Block {
    start: usize,
    truth: BooleanArray,
    errors: Vec<RowDataError>,
}

impl Block {
    fn index(&self, position: usize) -> Option<usize> {
        position
            .checked_sub(self.start)
            .filter(|index| *index < self.truth.len())
    }
}

/// Output rows chosen so far. Each row names its source rows, and the values
/// are copied when the page is complete.
struct Page {
    segments: Vec<Segment>,
    /// The input row each output row repeats.
    rows: Vec<Option<(usize, usize)>>,
    /// By measure read. An absent position yields NULL.
    measures: Vec<Vec<Option<(usize, usize)>>>,
    extent: OutputExtent,
    layout: Layout,
}

impl Page {
    fn new(schema: &ChunkSchemaRef, measures: usize) -> ExecutionResult<Self> {
        Ok(Self {
            segments: Vec::new(),
            rows: Vec::new(),
            measures: vec![Vec::new(); measures],
            extent: OutputExtent::default(),
            layout: Layout::new(schema)?,
        })
    }

    fn select(&mut self, rows: &Rows, position: usize) -> ExecutionResult<(usize, usize)> {
        let (segment, row) = rows.locate(position)?;
        let index = match self
            .segments
            .iter()
            .rposition(|held| held.start == segment.start)
        {
            Some(index) => index,
            None => {
                self.segments.push(Segment {
                    start: segment.start,
                    chunk: segment.chunk.clone(),
                });
                self.segments.len() - 1
            }
        };
        Ok((index, row))
    }

    /// `false` leaves the match to the next page.
    fn push(
        &mut self,
        scan: &Scan,
        rows: &Rows,
        plan: &PatternPlan,
        schema: &ChunkSchemaRef,
        pages: WorkPages,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let source = self.select(rows, scan.start)?;
        let mut selected = Vec::with_capacity(plan.measures.len());
        for read in &plan.measures {
            selected.push(match scan.resolve(&read.navigation) {
                Some(position) => Some(self.select(rows, position)?),
                None => None,
            });
        }
        let first = self.extent.rows == 0;
        let mut bytes = 0;
        for (index, slot) in schema.slots().iter().enumerate() {
            let (column, choice) = match index.checked_sub(plan.input_width) {
                None => (index, Some(source)),
                Some(measure) => (plan.measures[measure].column, selected[measure]),
            };
            // An absent value occupies no more than its own validity bit.
            let Some((segment, row)) = choice else {
                continue;
            };
            let array = &self.segments[segment].chunk.columns()[column];
            if !self.layout.fits(index, array, row, first, control)? {
                return Ok(false);
            }
            bytes += indexed_row_bytes(array, slot.field().data_type(), row, control)?;
        }
        if !self.extent.try_push(bytes, pages.output_policy()) {
            return Ok(false);
        }
        self.rows.push(Some(source));
        for (choices, choice) in self.measures.iter_mut().zip(selected) {
            choices.push(choice);
        }
        Ok(true)
    }

    fn full(&self, pages: WorkPages) -> bool {
        self.extent.rows >= pages.rows()
            || self.extent.bytes >= u128::from(pages.output_policy().soft_target_new_column_bytes)
    }

    fn build(
        self,
        plan: &PatternPlan,
        schema: &ChunkSchemaRef,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Chunk> {
        let factory = control.construction_factory()?;
        let creation = SortCreation::new(factory, schema);
        let owner = factory.begin_typed_construction(schema)?;
        let host: Arc<dyn AggregateStateAllocator> = control.state_host();
        let count = self.rows.len();
        let mut columns = creation.vector(schema.slots().len(), owner.as_ref())?;
        let mut sources = Vec::with_capacity(self.segments.len());
        for (index, slot) in schema.slots().iter().enumerate() {
            let (column, choices) = match index.checked_sub(plan.input_width) {
                None => (index, &self.rows),
                Some(measure) => (plan.measures[measure].column, &self.measures[measure]),
            };
            sources.clear();
            sources.extend(
                self.segments
                    .iter()
                    .map(|segment| Some(&segment.chunk.columns()[column])),
            );
            columns.push(assemble_indexed_values_in(
                slot.field().data_type(),
                &sources,
                choices,
                Arc::clone(&host),
                control,
            )?);
        }
        let chunk = Chunk::try_new_typed_with_transferred_columns_observed::<ConstructionFailure, _>(
            Arc::clone(schema),
            columns,
            count,
            owner.storage_lifetime(),
            |_| None,
            |step| owner.observe(0, &[], step),
        )?;
        if chunk
            .columns()
            .iter()
            .any(|column| contains_views(column.data_type()))
        {
            return creation.retain_chunk_range(&chunk, 0, count, control);
        }
        Ok(chunk)
    }
}

struct RowPatternOperator {
    program: Arc<LocalProgram>,
    plan: Arc<PatternPlan>,
    control: RuntimeKernelControl,
    output: Option<ChunkSchemaRef>,
    /// In the order of `PatternPlan::roots`.
    instances: Option<Vec<CompiledExpressionInstance>>,
    /// By label.
    blocks: Vec<Option<Block>>,
    stream: Stream,
    rows: Rows,
    scan: Scan,
    page: Option<Page>,
    batch: BatchedOutput,
}

impl RowPatternOperator {
    fn run(&mut self, ctx: &mut DriverStep<'_>, input: u64) -> ExecutionResult<StepResult> {
        ctx.checkpoint()?;
        let pages = ctx.pages();
        let mut output = self.batch.append(pages, &self.control)?;
        let mut waiting = false;
        while output.is_none() && !waiting {
            let (block, suspended) = self.advance(ctx)?;
            waiting = suspended;
            if let Some(block) = block {
                self.batch.queue(block, None);
                output = self.batch.append(pages, &self.control)?;
            } else if !waiting {
                // The step has spent its budget.
                break;
            }
        }
        if output.is_none() && !self.batch.has_pending() {
            output = if self.scan.drained(&self.rows) {
                self.batch.flush(&self.control)?
            } else {
                self.batch.after_evaluation(&self.control)?
            };
        }
        let next = if self.batch.has_pending() || !waiting {
            NextStep::Runnable
        } else if !self.scan.ended {
            NextStep::NeedInput
        } else if self.batch.is_empty() {
            NextStep::Finished
        } else {
            NextStep::Runnable
        };
        Ok(StepResult::new(output, next, input))
    }

    /// Returns a completed block of matches, and whether the scan now waits
    /// for input. Neither means that the step has spent its budget.
    fn advance(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<(Option<Chunk>, bool)> {
        let pages = ctx.pages();
        let plan = Arc::clone(&self.plan);
        let schema = self
            .output
            .clone()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let allocator = AggregateAllocator(self.control.state_host());
        // Unadmitted rows are always in the newest segment.
        let incoming = self
            .rows
            .segments
            .back()
            .filter(|_| self.scan.admitted < self.rows.end)
            .map(|segment| (segment.start, segment.chunk.clone()));
        let keys = incoming
            .as_ref()
            .map(|(_, chunk)| {
                KeyBatch::bind(
                    &plan.keys,
                    plan.keys.len(),
                    chunk.columns(),
                    chunk.len(),
                    allocator.clone(),
                    &self.control,
                )
            })
            .transpose()?;
        let control = self.control.clone();
        let mut work = EvaluationCheckpoints::new(&control);
        loop {
            if self.scan.matched {
                let page = match &mut self.page {
                    Some(page) => page,
                    None => self.page.insert(Page::new(&schema, plan.measures.len())?),
                };
                let full = if page.push(&self.scan, &self.rows, &plan, &schema, pages, &control)? {
                    let full = page.full(pages);
                    self.scan.restart(self.scan.start + self.scan.labels.len());
                    self.rows.release(self.scan.start);
                    full
                } else {
                    true
                };
                if full {
                    return Ok((self.finish_page(&schema)?, false));
                }
                continue;
            }
            let position = self.scan.start + self.scan.labels.len();
            let testable = position < self.scan.admitted;
            let exhausted = self.scan.admitted == self.rows.end;
            if !testable
                && exhausted
                && (!self.scan.closed || self.scan.start == self.scan.admitted)
            {
                work.finish()?;
                return Ok((self.finish_page(&schema)?, true));
            }
            if ctx.step_work().take(pages.rows(), 1) == 0 {
                work.finish()?;
                return Ok((None, false));
            }
            work.step()?;
            if testable {
                self.test(position)?;
            } else if self.scan.closed {
                if self.scan.start < self.scan.admitted {
                    // The attempt ran out of rows.
                    self.fail_attempt();
                } else {
                    self.scan.closed = false;
                    self.scan.partition = self.scan.admitted;
                    self.scan.admitted += 1;
                }
            } else {
                let ((start, _), keys) = incoming
                    .as_ref()
                    .zip(keys.as_ref())
                    .ok_or_else(|| invalid_batch("row pattern input row is absent"))?;
                let boundary = self.stream.at(
                    keys,
                    self.scan.admitted - start,
                    allocator.clone(),
                    &mut work,
                )?;
                if boundary == Boundary::Partition && self.scan.admitted != self.scan.partition {
                    self.scan.closed = true;
                } else {
                    self.scan.admitted += 1;
                }
            }
        }
    }

    fn finish_page(&mut self, schema: &ChunkSchemaRef) -> ExecutionResult<Option<Chunk>> {
        self.page
            .take()
            .map(|page| page.build(&self.plan, schema, &self.control))
            .transpose()
    }

    fn fail_attempt(&mut self) {
        self.scan.restart(self.scan.start + 1);
        self.rows.release(self.scan.start);
    }

    /// Label one row and test it. The label is visible to its own condition.
    fn test(&mut self, position: usize) -> ExecutionResult<()> {
        let label = self.plan.sequence[self.scan.labels.len()];
        self.scan.labels.push(label);
        if self.accepts(label, position)? {
            self.scan.matched = self.scan.labels.len() == self.plan.sequence.len();
        } else {
            self.fail_attempt();
        }
        Ok(())
    }

    fn accepts(&mut self, label: RowPatternLabel, position: usize) -> ExecutionResult<bool> {
        let plan = Arc::clone(&self.plan);
        let Some(condition) = &plan.conditions[label.index()] else {
            return Ok(true);
        };
        let known = self.blocks[label.index()]
            .as_ref()
            .and_then(|block| Some((block, block.index(position)?)));
        if let Some((block, index)) = known {
            return self.settle(condition, block, index);
        }
        let block = if condition.row_local {
            let (segment, row) = self.rows.locate(position)?;
            let rows = segment.chunk.len() - row;
            let mut columns = Vec::with_capacity(condition.reads.len());
            for read in &condition.reads {
                let column = &segment.chunk.columns()[plan.reads[*read].column];
                columns.push(column.slice(row, rows));
            }
            self.evaluate(condition, columns, position, rows)?
        } else {
            let mut columns = Vec::with_capacity(condition.reads.len());
            for read in &condition.reads {
                let bound = &plan.reads[*read];
                columns.push(match self.scan.resolve(&bound.navigation) {
                    Some(position) => {
                        let (segment, row) = self.rows.locate(position)?;
                        segment.chunk.columns()[bound.column].slice(row, 1)
                    }
                    None => new_null_array(plan.reads_schema.field(*read).data_type(), 1),
                });
            }
            self.evaluate(condition, columns, position, 1)?
        };
        let accepted = self.settle(condition, &block, 0)?;
        if condition.row_local {
            self.blocks[label.index()] = Some(block);
        }
        Ok(accepted)
    }

    /// Only a tested row can raise the error its condition met.
    fn settle(&self, condition: &Condition, block: &Block, index: usize) -> ExecutionResult<bool> {
        if let Ok(error) = block
            .errors
            .binary_search_by_key(&index, RowDataError::selected_ordinal)
        {
            let error = RequiredExpressionRowError::try_new(
                condition.root.root,
                Selection::all(block.truth.len()),
                block.errors[error].clone(),
            )?;
            return Err(self.control.project_required_failure(error.into()));
        }
        Ok(block.truth.is_valid(index) && block.truth.value(index))
    }

    fn evaluate(
        &mut self,
        condition: &Condition,
        columns: Vec<ArrayRef>,
        start: usize,
        rows: usize,
    ) -> ExecutionResult<Block> {
        let control = &self.control;
        instances(
            &mut self.instances,
            &self.program,
            &self.plan.roots,
            control,
        )?;
        let ordinal = self
            .plan
            .roots
            .iter()
            .position(|root| *root == condition.root)
            .ok_or_else(|| binding_failure("row pattern condition is absent"))?;
        let instance = &mut self
            .instances
            .as_mut()
            .expect("instances were just prepared")[ordinal];
        let declared = &self.plan.reads_schema;
        let fields: Vec<_> = condition
            .reads
            .iter()
            .zip(&columns)
            .map(|(read, column)| {
                let field = declared.field(*read);
                field.clone().with_data_type(column.data_type().clone())
            })
            .collect();
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|_| invalid_batch("row pattern condition input differs from its layout"))?;
        // Both sides come from the same checked read, whose complete type
        // the program has already verified.
        let input = EvaluationInput::try_projected_observed(
            &batch,
            declared,
            &condition.projection,
            None,
            control,
            |_, _| Ok(true),
        )?;
        let selection = Selection::all(rows);
        let mut scope = crate::runtime::scalar_memory::RuntimeScalarMemoryScope::new(control);
        let (_, truth, errors) = instance
            .evaluate_on_batch(
                &EvaluationBatch::new(input),
                ScalarInvocationScope::new(selection, selection),
                ScalarInvocationActivation::Activated,
                control,
                &mut scope,
            )
            .map_err(ExecutionFailure::from)
            .map_err(|cause| control.project_required_failure(cause))?
            .into_parts();
        let truth = truth
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| invalid_batch("row pattern condition is not boolean"))?
            .clone();
        Ok(Block {
            start,
            truth,
            errors: errors.into_vec(),
        })
    }
}

impl OperatorLifecycle for RowPatternOperator {
    fn name(&self) -> &str {
        "ROW_PATTERN"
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
                .create_compiled_chunk_schema(&self.plan.layout)?,
        );
        Ok(())
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }
    fn begin_exit(&mut self, _: ExitReason) -> ExecutionResult<()> {
        self.blocks.clear();
        self.rows = Rows::default();
        self.page = None;
        self.instances = None;
        self.batch.clear();
        Ok(())
    }
}

impl InputEncodingPolicy for RowPatternOperator {}

impl TransformKernel for RowPatternOperator {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let chunk = compact_growing_chunk(
            input.into_chunk(),
            Some(self.control.construction_factory()?),
            &self.control,
        )?;
        let chunk = retain_input(chunk, &self.control)?;
        let count = chunk.len() as u64;
        self.rows.push(chunk);
        self.run(ctx, count)
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.run(ctx, 0)
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.scan.ended = true;
        self.scan.closed = true;
        self.run(ctx, 0)
    }
}

#[cfg(test)]
mod tests;
