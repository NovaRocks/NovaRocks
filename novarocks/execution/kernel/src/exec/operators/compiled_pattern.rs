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
//! its own start. After a match, the skip clause names the next start. Rows
//! before the current start are released, so a partition is held only while a
//! match still needs it.
//!
//! A match returns one row or all of its rows. The rows leave one at a time,
//! and a measure read follows them, so it never looks past the row it is
//! returned with.

mod matcher;

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, StringArray, new_null_array};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use novarocks_expression::{
    CompiledExpressionInstance, EvaluationBatch, EvaluationInput, InputColumnProjection,
    RequiredExpressionRowError,
};
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection};
use novarocks_functions::control_values::assemble_indexed_values_in;
use novarocks_functions::{
    AggregateStateAllocator, EvaluationCheckpoints, RowDataError, ScalarInvocationActivation,
    ScalarInvocationScope, Selection,
};
use novarocks_local_program::{
    LocalProgram, LocalRowPattern, ProgramNodeId, ProgramRootRef, SlotId, StaticLayout,
};
use novarocks_scalar_types::{
    FunctionValueType, FunctionVolatility, RowPatternLabel, RowPatternNavigation, RowPatternOutput,
    RowPatternRead, RowPatternSkip, RowPatternSource, ValueTypeStorageLifetime,
};
use novarocks_value_arrays::ordered::Order;

use self::matcher::{Dependencies, Fact, Match, Matcher, Program, Tracked};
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
use crate::runtime::task::{ExecutionFailure, ExecutionReason, ExecutionResult};

/// Partition keys are only compared for equality, so any order does.
const PARTITION_ORDER: Order = Order {
    descending: false,
    nulls_first: false,
};

fn binding_failure(message: &'static str) -> ExecutionFailure {
    program_binding_failure(FragmentBindingErrorKind::InvalidAssignment, message)
}

/// The skip clause names no row that the search can continue at.
#[derive(Debug)]
enum SkipFailure {
    AbsentLabel,
    FirstRow,
}

impl fmt::Display for SkipFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AbsentLabel => {
                "AFTER MATCH SKIP failed: pattern variable is not present in match"
            }
            Self::FirstRow => "AFTER MATCH SKIP failed: cannot skip to first row of match",
        })
    }
}

impl std::error::Error for SkipFailure {}

impl FailureProjection for SkipFailure {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, ExecutionReason::RowPatternSkip.reason())
    }
}

/// One navigated value. An input is a column ordinal.
struct Read {
    source: RowPatternSource<usize>,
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
                    source: match read.source {
                        RowPatternSource::Input(source) => RowPatternSource::Input(
                            input
                                .iter()
                                .position(|slot| *slot == source)
                                .ok_or_else(|| {
                                    binding_failure("row pattern reads an absent column")
                                })?,
                        ),
                        RowPatternSource::Classifier => RowPatternSource::Classifier,
                        RowPatternSource::MatchNumber => RowPatternSource::MatchNumber,
                    },
                    navigation: read.navigation.clone(),
                })
            })
            .collect()
    }
}

/// One channel of a condition.
struct ConditionRead {
    /// Ordinal into the reads.
    ordinal: usize,
    source: RowPatternSource<usize>,
    /// Ordinal of the tracked fact, or the row being tested.
    tracked: Option<usize>,
}

/// The condition of one label and the only channels it reads.
struct Condition {
    label: RowPatternLabel,
    root: ProgramRootRef,
    /// In ascending order of their ordinals.
    reads: Vec<ConditionRead>,
    projection: Arc<InputColumnProjection>,
    /// The value for a row depends on that row alone, so a run of rows can
    /// be evaluated at once. A row's error is raised only if the row is tested.
    row_local: bool,
}

struct PatternPlan {
    layout: StaticLayout,
    keys: Vec<OrderKey>,
    matcher: Program,
    skip: RowPatternSkip,
    output: RowPatternOutput,
    /// By label, its name.
    names: ArrayRef,
    /// By label. A label without a condition accepts every row.
    conditions: Vec<Option<Condition>>,
    roots: Vec<ProgramRootRef>,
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
        let reads = Read::bind(&spec.reads, input.slots())?;
        let mut dependencies = Dependencies {
            tracked: Vec::new(),
            conditions: vec![Vec::new(); spec.labels.len()],
        };
        for (label, root) in &spec.definitions {
            let condition =
                Condition::bind(program, *label, *root, &reads, &mut dependencies.tracked)?;
            let tracked = condition.reads.iter().filter_map(|read| read.tracked);
            dependencies.conditions[label.index()].extend(tracked);
            conditions[label.index()] = Some(condition);
            roots.push(*root);
        }
        Ok(Self {
            program: Arc::clone(program),
            plan: Arc::new(PatternPlan {
                keys,
                matcher: Program::compile(&spec.pattern, dependencies),
                skip: spec.skip.clone(),
                output: spec.output,
                names: Arc::new(StringArray::from_iter_values(&spec.labels)),
                conditions,
                roots,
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
        label: RowPatternLabel,
        site: ProgramRootRef,
        reads: &[Read],
        tracked: &mut Vec<Tracked>,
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
        let mut bound = Vec::with_capacity(ordinals.len());
        for ordinal in &ordinals {
            let read = reads
                .get(*ordinal)
                .ok_or_else(|| binding_failure("row pattern condition reads an absent channel"))?;
            let labels = &read.navigation.labels;
            // The tested row already has this label, so it is the latest one.
            let current = read.navigation.is_current() || labels.contains(&label);
            row_local &= current && matches!(read.source, RowPatternSource::Input(_));
            bound.push(ConditionRead {
                ordinal: *ordinal,
                source: read.source,
                tracked: (!current).then(|| {
                    let wanted = Tracked {
                        labels: labels.clone(),
                        fact: match read.source {
                            RowPatternSource::Classifier => Fact::Label,
                            _ => Fact::Row,
                        },
                    };
                    let known = tracked.iter().position(|known| *known == wanted);
                    known.unwrap_or_else(|| {
                        tracked.push(wanted);
                        tracked.len() - 1
                    })
                }),
            });
        }
        Ok(Self {
            label,
            root: site,
            projection: Arc::new(InputColumnProjection::from_owned(
                ordinals,
                ValueTypeStorageLifetime::pure(),
            )),
            reads: bound,
            row_local,
        })
    }
}

impl OperatorFactory for RowPatternOperatorFactory {
    fn name(&self) -> &str {
        "ROW_PATTERN"
    }
    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(RowPatternOperator {
            program: Arc::clone(&self.program),
            plan: Arc::clone(&self.plan),
            control: RuntimeKernelControl::new(Arc::clone(&self.error))
                .at_expression_node(self.node),
            output: None,
            instances: None,
            stream: Stream::default(),
            rows: Rows::default(),
            scan: Scan::default(),
            matcher: Matcher::default(),
            page: None,
            batch: BatchedOutput::new(self.prompt),
        }))
    }
}

struct Segment {
    start: usize,
    chunk: Chunk,
    /// By label, the row-local conditions that were evaluated for every row.
    truths: Vec<Option<Truth>>,
}

/// Retained input, addressed by its position in the whole input.
#[derive(Default)]
struct Rows {
    segments: VecDeque<Segment>,
    end: usize,
}

impl Rows {
    fn push(&mut self, chunk: Chunk, labels: usize) {
        if chunk.is_empty() {
            return;
        }
        let start = self.end;
        self.end += chunk.len();
        let mut truths = Vec::new();
        truths.resize_with(labels, || None);
        self.segments.push_back(Segment {
            start,
            chunk,
            truths,
        });
    }

    /// The index of a segment and the row inside it.
    fn locate(&self, position: usize) -> ExecutionResult<(usize, usize)> {
        let index = self
            .segments
            .partition_point(|segment| segment.start + segment.chunk.len() <= position);
        self.segments
            .get(index)
            .filter(|segment| segment.start <= position)
            .map(|segment| (index, position - segment.start))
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
    /// The attempt has begun.
    attempting: bool,
    /// The outcome of the current attempt, while it still has rows to return.
    outcome: Option<Outcome>,
    /// Matches found in the partition so far.
    matches: i64,
    /// No match covers a row from here on.
    covered: usize,
}

impl Scan {
    fn drained(&self, rows: &Rows) -> bool {
        self.ended && self.start == rows.end
    }

    /// Where the search continues after a match.
    fn skip(&self, matched: &Match, skip: &RowPatternSkip) -> Result<usize, SkipFailure> {
        // An empty match has no rows to skip.
        if matched.length == 0 {
            return Ok(self.start + 1);
        }
        let target = match skip {
            RowPatternSkip::PastLastRow => return Ok(self.start + matched.length),
            RowPatternSkip::ToNextRow => return Ok(self.start + 1),
            RowPatternSkip::ToFirst(labels) => matched.first(labels),
            RowPatternSkip::ToLast(labels) => matched.last(labels),
        };
        match target {
            None => Err(SkipFailure::AbsentLabel),
            Some(0) => Err(SkipFailure::FirstRow),
            Some(row) => Ok(self.start + row),
        }
    }
}

/// The row that a measure read selects, as its place in the match.
#[derive(Clone, Copy)]
struct Selected {
    row: usize,
    label: RowPatternLabel,
}

/// What an attempt returns. Its rows are places in the match.
struct Outcome {
    /// Has no rows after a failed attempt.
    matched: Match,
    /// Absent after a failed attempt.
    number: Option<i64>,
    /// Where the search continues.
    next: usize,
    /// One row stands for the whole attempt.
    whole: bool,
    /// Rows of the match that were passed, and the run of the following one.
    passed: usize,
    run: usize,
    /// By measure read, what it selects among the passed rows.
    selected: Vec<Option<Selected>>,
    /// The row to return next.
    row: Option<usize>,
}

impl Outcome {
    fn new(matched: Match, number: Option<i64>, next: usize, whole: bool, reads: usize) -> Self {
        Self {
            matched,
            number,
            next,
            whole,
            passed: 0,
            run: 0,
            selected: vec![None; reads],
            row: None,
        }
    }

    /// Finds the row to return next, unless it is known.
    fn find_row(&mut self, plan: &PatternPlan) -> Option<usize> {
        while self.row.is_none() {
            let Some(run) = self.matched.runs.get(self.run) else {
                self.row = std::mem::take(&mut self.whole).then_some(0);
                break;
            };
            let end = self.matched.runs.get(self.run + 1);
            let end = end.map_or(self.matched.length, |run| run.start);
            // Only a returned row needs to see where the reads stand.
            let returned = !plan.output.is_one_row() && !run.excluded;
            let row = if returned { self.passed } else { end - 1 };
            for (selected, read) in self.selected.iter_mut().zip(&plan.measures) {
                let navigation = &read.navigation;
                if navigation.is_current() || navigation.labels.contains(&run.label) {
                    *selected = Some(Selected {
                        row,
                        label: run.label,
                    });
                }
            }
            self.passed = row + 1;
            self.run += usize::from(self.passed == end);
            self.row = returned.then_some(row);
        }
        self.row
    }
}

/// The values of one condition for a run of rows.
struct Truth {
    values: BooleanArray,
    errors: Vec<RowDataError>,
}

/// Output rows chosen so far. Each row names its source rows, and the values
/// are copied when the page is complete.
struct Page {
    segments: Vec<(usize, Chunk)>,
    /// The input row each output row repeats.
    rows: Vec<Option<(usize, usize)>>,
    /// By measure read. An absent position yields NULL. A label name is a row
    /// of the only source `PatternPlan::names`, a match number of `numbers`.
    measures: Vec<Vec<Option<(usize, usize)>>>,
    numbers: Vec<i64>,
    extent: OutputExtent,
    layout: Layout,
}

impl Page {
    fn new(schema: &ChunkSchemaRef, measures: usize) -> ExecutionResult<Self> {
        Ok(Self {
            segments: Vec::new(),
            rows: Vec::new(),
            measures: vec![Vec::new(); measures],
            numbers: Vec::new(),
            extent: OutputExtent::default(),
            layout: Layout::new(schema)?,
        })
    }

    fn select(&mut self, rows: &Rows, position: usize) -> ExecutionResult<(usize, usize)> {
        let (segment, row) = rows.locate(position)?;
        let segment = &rows.segments[segment];
        let held = &self.segments;
        let index = match held.iter().rposition(|(start, _)| *start == segment.start) {
            Some(index) => index,
            None => {
                self.segments.push((segment.start, segment.chunk.clone()));
                self.segments.len() - 1
            }
        };
        Ok((index, row))
    }

    /// Adds the row that the outcome of the attempt at `start` stands at.
    /// `false` leaves the row to the next page.
    fn push(
        &mut self,
        start: usize,
        outcome: &Outcome,
        row: usize,
        rows: &Rows,
        plan: &PatternPlan,
        schema: &ChunkSchemaRef,
        pages: WorkPages,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let source = self.select(rows, start + row)?;
        let mut chosen = Vec::with_capacity(plan.measures.len());
        for (read, selected) in plan.measures.iter().zip(&outcome.selected) {
            chosen.push(match read.source {
                RowPatternSource::Input(_) => selected
                    .map(|selected| self.select(rows, start + selected.row))
                    .transpose()?,
                RowPatternSource::Classifier => {
                    selected.map(|selected| (0, selected.label.index()))
                }
                RowPatternSource::MatchNumber => outcome.number.map(|_| (0, self.numbers.len())),
            });
        }
        let first = self.extent.rows == 0;
        let mut bytes = 0;
        for (index, slot) in schema.slots().iter().enumerate() {
            let (value, choice) = match index.checked_sub(plan.input_width) {
                None => (RowPatternSource::Input(index), Some(source)),
                Some(measure) => (plan.measures[measure].source, chosen[measure]),
            };
            // An absent value occupies no more than its own validity bit.
            let Some((segment, row)) = choice else {
                continue;
            };
            let array = match value {
                RowPatternSource::Input(column) => &self.segments[segment].1.columns()[column],
                RowPatternSource::Classifier => &plan.names,
                RowPatternSource::MatchNumber => {
                    bytes += size_of::<i64>() as u128;
                    continue;
                }
            };
            if !self.layout.fits(index, array, row, first, control)? {
                return Ok(false);
            }
            bytes += indexed_row_bytes(array, slot.field().data_type(), row, control)?;
        }
        if !self.extent.try_push(bytes, pages.output_policy()) {
            return Ok(false);
        }
        self.rows.push(Some(source));
        for (choices, choice) in self.measures.iter_mut().zip(chosen) {
            choices.push(choice);
        }
        self.numbers.extend(outcome.number);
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
        let numbers: ArrayRef = Arc::new(Int64Array::from(self.numbers));
        let mut sources = Vec::with_capacity(self.segments.len());
        for (index, slot) in schema.slots().iter().enumerate() {
            let (value, choices) = match index.checked_sub(plan.input_width) {
                None => (RowPatternSource::Input(index), &self.rows),
                Some(measure) => (plan.measures[measure].source, &self.measures[measure]),
            };
            sources.clear();
            match value {
                RowPatternSource::Input(column) => {
                    let segments = self.segments.iter();
                    sources.extend(segments.map(|(_, chunk)| Some(&chunk.columns()[column])));
                }
                RowPatternSource::Classifier => sources.push(Some(&plan.names)),
                RowPatternSource::MatchNumber => sources.push(Some(&numbers)),
            }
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

/// What the current attempt can do with the rows known so far.
enum Next {
    /// Follow the steps that take no row.
    Expand,
    /// Test the next row.
    Test,
}

struct RowPatternOperator {
    program: Arc<LocalProgram>,
    plan: Arc<PatternPlan>,
    control: RuntimeKernelControl,
    output: Option<ChunkSchemaRef>,
    /// In the order of `PatternPlan::roots`.
    instances: Option<Vec<CompiledExpressionInstance>>,
    stream: Stream,
    rows: Rows,
    scan: Scan,
    matcher: Matcher,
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

    /// Returns a completed block of rows, and whether the scan now waits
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
            if let Some(outcome) = &mut self.scan.outcome {
                work.step()?;
                let Some(row) = outcome.find_row(&plan) else {
                    let next = outcome.next;
                    self.restart(next);
                    continue;
                };
                let page = match &mut self.page {
                    Some(page) => page,
                    None => self.page.insert(Page::new(&schema, plan.measures.len())?),
                };
                let start = self.scan.start;
                let pushed = page.push(
                    start, outcome, row, &self.rows, &plan, &schema, pages, &control,
                )?;
                if pushed {
                    outcome.row = None;
                }
                if !pushed || page.full(pages) {
                    return Ok((self.finish_page(&schema)?, false));
                }
                continue;
            }
            // An attempt needs its first row before it begins.
            let active = self.scan.start < self.scan.admitted;
            if active && !self.scan.attempting {
                self.matcher.start(&plan.matcher);
                self.scan.attempting = true;
            }
            let position = self.scan.start + self.matcher.length();
            let present = position < self.scan.admitted;
            let next = if !active {
                None
            } else if !self.matcher.is_expanded() {
                let known = present || self.scan.closed || !plan.matcher.needs_end();
                known.then_some(Next::Expand)
            } else if self.matcher.is_done() || (!present && self.scan.closed) {
                let reads = plan.measures.len();
                let start = self.scan.start;
                match self.matcher.take_match() {
                    Some(matched) => {
                        // A match without a valid continuation returns no row.
                        let next = self.scan.skip(&matched, &plan.skip);
                        let next = next.map_err(ExecutionFailure::from_domain)?;
                        self.scan.matches += 1;
                        self.scan.covered = self.scan.covered.max(start + matched.length);
                        let whole = if matched.length == 0 {
                            plan.output.shows_empty()
                        } else {
                            plan.output.is_one_row()
                        };
                        let number = Some(self.scan.matches);
                        let outcome = Outcome::new(matched, number, next, whole, reads);
                        self.scan.outcome = Some(outcome);
                    }
                    None if plan.output.shows_unmatched() && start >= self.scan.covered => {
                        let outcome = Outcome::new(Match::default(), None, start + 1, true, reads);
                        self.scan.outcome = Some(outcome);
                    }
                    None => self.restart(start + 1),
                }
                continue;
            } else {
                present.then_some(Next::Test)
            };
            let exhausted = self.scan.admitted == self.rows.end;
            if next.is_none() && exhausted && (!self.scan.closed || !active) {
                work.finish()?;
                return Ok((self.finish_page(&schema)?, true));
            }
            if ctx.step_work().take(pages.rows(), 1) == 0 {
                work.finish()?;
                return Ok((None, false));
            }
            work.step()?;
            if let Some(next) = next {
                match next {
                    Next::Expand => {
                        let at_start = self.scan.start == self.scan.partition;
                        let program = &plan.matcher;
                        self.matcher
                            .expand(program, at_start, !present, &mut work)?;
                    }
                    Next::Test => self.test(position)?,
                }
            } else if self.scan.closed {
                self.scan.closed = false;
                self.scan.matches = 0;
                self.scan.partition = self.scan.admitted;
                self.scan.admitted += 1;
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

    fn restart(&mut self, start: usize) {
        self.scan.start = start;
        self.scan.attempting = false;
        self.scan.outcome = None;
        self.rows.release(start);
    }

    /// Tests the label of every waiting thread against one row. A label is
    /// visible to its own condition.
    fn test(&mut self, position: usize) -> ExecutionResult<()> {
        let plan = Arc::clone(&self.plan);
        let labels = self.matcher.labels(&plan.matcher).collect::<Vec<_>>();
        let mut accepted = vec![true; labels.len()];
        let mut failure = None::<(usize, ExecutionFailure)>;
        for (first, label) in labels.iter().enumerate() {
            let Some(condition) = &plan.conditions[label.index()] else {
                continue;
            };
            if labels[..first].contains(label) {
                continue;
            }
            let threads = (first..labels.len())
                .filter(|thread| labels[*thread] == *label)
                .collect::<Vec<_>>();
            let mut settle = |thread: usize, answer: ExecutionResult<bool>| match answer {
                Ok(answer) => accepted[thread] = answer,
                // The preferred thread meets its error first.
                Err(error) if failure.as_ref().is_none_or(|(known, _)| thread < *known) => {
                    failure = Some((thread, error));
                }
                Err(_) => {}
            };
            if condition.row_local {
                let (segment, row) = self.rows.locate(position)?;
                if self.rows.segments[segment].truths[label.index()].is_none() {
                    let chunk = &self.rows.segments[segment].chunk;
                    let rows = chunk.len();
                    let columns = condition.reads.iter();
                    let columns = columns
                        .filter_map(|read| read.source.input())
                        .map(|column| chunk.columns()[column].clone())
                        .collect();
                    let truth = self.evaluate(condition, columns, rows)?;
                    self.rows.segments[segment].truths[label.index()] = Some(truth);
                }
                let truth = self.rows.segments[segment].truths[label.index()]
                    .as_ref()
                    .expect("the condition was just evaluated");
                match self.answer(condition, truth, row) {
                    Ok(answer) => threads.iter().for_each(|it| settle(*it, Ok(answer))),
                    error => settle(first, error),
                }
            } else {
                let columns = self.gather(condition, &threads, position)?;
                let truth = self.evaluate(condition, columns, threads.len())?;
                for (row, thread) in threads.iter().enumerate() {
                    settle(*thread, self.answer(condition, &truth, row));
                }
            }
        }
        if let Some((_, error)) = failure {
            return Err(error);
        }
        self.matcher.accept(&plan.matcher, &accepted);
        Ok(())
    }

    /// The values that a condition reads, one row for each thread.
    fn gather(
        &self,
        condition: &Condition,
        threads: &[usize],
        position: usize,
    ) -> ExecutionResult<Vec<ArrayRef>> {
        let program = &self.plan.matcher;
        let current = self.rows.locate(position)?;
        let mut columns = Vec::with_capacity(condition.reads.len());
        for read in &condition.reads {
            let mut choices = Vec::with_capacity(threads.len());
            for thread in threads {
                let tracked = |fact| self.matcher.tracked(program, *thread, fact);
                choices.push(match (read.source, read.tracked) {
                    (RowPatternSource::Input(_), None) => Some(current),
                    (RowPatternSource::Input(_), Some(fact)) => tracked(fact)
                        .map(|row| self.rows.locate(self.scan.start + row))
                        .transpose()?,
                    (RowPatternSource::Classifier, None) => Some((0, condition.label.index())),
                    (RowPatternSource::Classifier, Some(fact)) => {
                        tracked(fact).map(|label| (0, label))
                    }
                    (RowPatternSource::MatchNumber, _) => Some((0, 0)),
                });
            }
            let segments = &self.rows.segments;
            // The attempt would become the next match of its partition.
            let number: Option<ArrayRef> = (read.source == RowPatternSource::MatchNumber)
                .then(|| Arc::new(Int64Array::from_value(self.scan.matches + 1, 1)) as _);
            let sources = read.source.input().map_or(1, |_| segments.len());
            let column = |segment: usize| match (read.source, &number) {
                (RowPatternSource::Input(column), _) => &segments[segment].chunk.columns()[column],
                (_, Some(number)) => number,
                (_, None) => &self.plan.names,
            };
            let declared = self.plan.reads_schema.field(read.ordinal).data_type();
            columns.push(match choices[..] {
                [Some((segment, row))] => column(segment).slice(row, 1),
                [None] => new_null_array(declared, 1),
                _ => {
                    let sources = (0..sources).map(|it| Some(column(it)));
                    assemble_indexed_values_in(
                        declared,
                        &sources.collect::<Vec<_>>(),
                        &choices,
                        self.control.state_host(),
                        &self.control,
                    )?
                }
            });
        }
        Ok(columns)
    }

    /// Only a tested row can raise the error its condition met.
    fn answer(&self, condition: &Condition, truth: &Truth, row: usize) -> ExecutionResult<bool> {
        if let Ok(error) = truth
            .errors
            .binary_search_by_key(&row, RowDataError::selected_ordinal)
        {
            let error = RequiredExpressionRowError::try_new(
                condition.root.root,
                Selection::all(truth.values.len()),
                truth.errors[error].clone(),
            )?;
            return Err(self.control.project_required_failure(error.into()));
        }
        Ok(truth.values.is_valid(row) && truth.values.value(row))
    }

    fn evaluate(
        &mut self,
        condition: &Condition,
        columns: Vec<ArrayRef>,
        rows: usize,
    ) -> ExecutionResult<Truth> {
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
                let field = declared.field(read.ordinal);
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
        let (_, values, errors) = instance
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
        let values = values
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| invalid_batch("row pattern condition is not boolean"))?
            .clone();
        Ok(Truth {
            values,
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
        self.rows = Rows::default();
        self.matcher = Matcher::default();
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
        self.rows.push(chunk, self.plan.conditions.len());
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
