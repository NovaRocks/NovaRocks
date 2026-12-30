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
//! returned with. Aggregates fold the rows they select, see `aggregates`.

mod aggregates;
mod matcher;

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, StringArray, new_null_array};
use arrow::datatypes::{DataType, Schema, SchemaRef};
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
    FunctionValueType, FunctionVolatility, RowPatternExtent, RowPatternLabel, RowPatternNavigation,
    RowPatternOutput, RowPatternRead, RowPatternSkip, RowPatternSource, ValueTypeStorageLifetime,
};
use novarocks_value_arrays::ordered::Order;

use self::aggregates::{Attempted, Call, Folding, Source};
use self::matcher::{Dependencies, Match, Matcher, Place, Program, Ranking};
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

/// How far reads leave the rows of their match.
#[derive(Clone, Copy, Default)]
struct Margins {
    before: usize,
    after: usize,
}

impl Margins {
    fn of<'a>(reads: impl IntoIterator<Item = &'a Read>) -> Self {
        let mut margins = Self::default();
        for read in reads {
            // Only a row that has a name can supply it.
            if read.source.input().is_none() {
                continue;
            }
            let distance = read.navigation.shift.unsigned_abs() as usize;
            let margin = match read.navigation.shift {
                0.. => &mut margins.after,
                _ => &mut margins.before,
            };
            *margin = distance.max(*margin);
        }
        margins
    }
}

/// One channel of a condition.
struct ConditionRead {
    /// Ordinal into the reads.
    ordinal: usize,
    source: RowPatternSource<usize>,
    place: Place,
    shift: isize,
}

/// The condition of a label and the only channels it reads.
struct Condition {
    root: ProgramRootRef,
    /// In ascending order of their ordinals.
    reads: Vec<ConditionRead>,
    /// Aggregates as ordinals of `PatternPlan::attempted`. Their channels
    /// follow the reads.
    calls: Vec<usize>,
    ordinals: Vec<usize>,
    projection: Arc<InputColumnProjection>,
    /// The value for a row depends only on rows at fixed distances from it, so
    /// a run of rows can be evaluated at once. A row's error is raised only if
    /// the row is tested.
    row_local: bool,
    margins: Margins,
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
    rows_schema: SchemaRef,
    reads_schema: SchemaRef,
    /// Aggregates of the conditions, with the fact that holds their rows. It
    /// is absent for one that no condition reads.
    attempted: Vec<(Call, Option<usize>)>,
    input_width: usize,
    measures: Vec<Read>,
    /// Labels of each measure read, as an ordinal of the distinct ones.
    rankings: Vec<Box<[RowPatternLabel]>>,
    ranked: Vec<usize>,
    /// Aggregates of the measures, with the ordinal of their labels.
    folded: Vec<(Call, usize)>,
    /// Of the conditions and of the measures.
    tested: Margins,
    returned: Margins,
}

/// Where an output column comes from, as an ordinal of its kind.
enum Column {
    Input(usize),
    Measure(usize),
    Folded(usize),
}

impl PatternPlan {
    fn column(&self, index: usize) -> Column {
        let Some(measure) = index.checked_sub(self.input_width) else {
            return Column::Input(index);
        };
        match measure.checked_sub(self.measures.len()) {
            None => Column::Measure(measure),
            Some(call) => Column::Folded(call),
        }
    }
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
        roots.extend(spec.definitions.iter().map(|(_, root)| *root));
        let rows = Read::bind(&spec.rows, input.slots())?;
        let mut attempted = Vec::new();
        let mut folded = Vec::new();
        for (ordinal, call) in spec.calls.iter().enumerate() {
            let call = Call::bind(program, node, ordinal, call, &rows, &mut roots)?;
            match call.extent {
                RowPatternExtent::Attempt => attempted.push((call, None)),
                RowPatternExtent::Running | RowPatternExtent::Whole => folded.push(call),
            }
        }
        let mut dependencies = Dependencies::new(spec.labels.len());
        for (label, root) in &spec.definitions {
            let condition = Condition::bind(
                program,
                *label,
                *root,
                &reads,
                &mut attempted,
                &mut dependencies,
            )?;
            conditions[label.index()] = Some(condition);
        }
        let measures = Read::bind(&spec.measures, input.slots())?;
        let mut rankings = Vec::<Box<[RowPatternLabel]>>::new();
        let mut rank = |labels: &[RowPatternLabel]| {
            let known = rankings.iter().position(|known| **known == *labels);
            known.unwrap_or_else(|| {
                rankings.push(labels.into());
                rankings.len() - 1
            })
        };
        let ranked = measures.iter();
        let ranked = ranked.map(|read| rank(&read.navigation.labels)).collect();
        let folded = folded.into_iter().map(|call| {
            let ranking = rank(&call.labels);
            (call, ranking)
        });
        let folded = folded.collect();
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
                rows_schema: Arc::clone(spec.rows_layout.schema()),
                reads_schema: Arc::clone(spec.reads_layout.schema()),
                attempted,
                input_width: input.slots().len(),
                tested: Margins::of(&reads),
                returned: Margins::of(&measures),
                measures,
                rankings,
                ranked,
                folded,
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
        calls: &mut [(Call, Option<usize>)],
        dependencies: &mut Dependencies,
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
        let (ordinals_of_reads, ordinals_of_calls) =
            ordinals.split_at(ordinals.partition_point(|ordinal| *ordinal < reads.len()));
        let mut bound = Vec::with_capacity(ordinals_of_reads.len());
        let mut folded = Vec::with_capacity(ordinals_of_calls.len());
        for ordinal in ordinals_of_calls {
            let ordinal = ordinal - reads.len();
            let (call, fact) = calls
                .get_mut(ordinal)
                .ok_or_else(|| binding_failure("row pattern condition reads an absent channel"))?;
            *fact = Some(dependencies.select(label, &call.labels, call.reads_names()));
            folded.push(ordinal);
            row_local = false;
        }
        for ordinal in ordinals_of_reads {
            let read = reads
                .get(*ordinal)
                .ok_or_else(|| binding_failure("row pattern condition reads an absent channel"))?;
            let place = dependencies.read(label, &read.source, &read.navigation);
            row_local &=
                place == Place::FromLast(0) && matches!(read.source, RowPatternSource::Input(_));
            bound.push(ConditionRead {
                ordinal: *ordinal,
                source: read.source,
                place,
                shift: read.navigation.shift as isize,
            });
        }
        let margins = Margins::of(ordinals_of_reads.iter().map(|ordinal| &reads[*ordinal]));
        Ok(Self {
            root: site,
            projection: Arc::new(InputColumnProjection::from_owned(
                ordinals.clone(),
                ValueTypeStorageLifetime::pure(),
            )),
            reads: bound,
            calls: folded,
            ordinals,
            row_local,
            margins,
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
            truths: Vec::new(),
            rows: Rows::default(),
            scan: Scan::default(),
            matcher: Matcher::default(),
            attempted: Vec::new(),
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

/// One value for each choice of a source array and a row in it. The sources of
/// an input column are the retained segments. The names and the number of the
/// match have one source each.
fn choose(
    source: RowPatternSource<usize>,
    declared: &DataType,
    choices: &[Option<(usize, usize)>],
    rows: &Rows,
    names: &ArrayRef,
    number: i64,
    control: &RuntimeKernelControl,
) -> ExecutionResult<ArrayRef> {
    let segments = &rows.segments;
    let number: Option<ArrayRef> = (source == RowPatternSource::MatchNumber)
        .then(|| Arc::new(Int64Array::from_value(number, 1)) as _);
    let sources = source.input().map_or(1, |_| segments.len());
    let column = |segment: usize| match (source, &number) {
        (RowPatternSource::Input(column), _) => &segments[segment].chunk.columns()[column],
        (_, Some(number)) => number,
        (_, None) => names,
    };
    Ok(match choices[..] {
        [Some((segment, row))] => column(segment).slice(row, 1),
        [None] => new_null_array(declared, 1),
        _ => {
            let sources = (0..sources).map(|it| Some(column(it)));
            assemble_indexed_values_in(
                declared,
                &sources.collect::<Vec<_>>(),
                choices,
                control.state_host(),
                control,
            )?
        }
    })
}

/// A batch of only the declared channels at `ordinals`.
fn projected(
    declared: &Schema,
    ordinals: impl Iterator<Item = usize>,
    columns: Vec<ArrayRef>,
    rows: usize,
) -> ExecutionResult<RecordBatch> {
    let fields = ordinals
        .zip(&columns)
        .map(|(ordinal, column)| {
            let field = declared.field(ordinal);
            field.clone().with_data_type(column.data_type().clone())
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|_| invalid_batch("row pattern expression input differs from its layout"))?;
    Ok(batch)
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
    /// The number that the current attempt gets if it matches.
    fn next_number(&self) -> i64 {
        self.matches + 1
    }

    fn drained(&self, rows: &Rows) -> bool {
        self.ended && self.start == rows.end
    }

    /// Whether every row before `end` is known, or does not exist.
    fn reaches(&self, end: usize) -> bool {
        self.closed || end <= self.admitted
    }

    /// The position `shift` rows from a row of the current attempt, unless it
    /// is outside the partition.
    fn shifted(&self, row: usize, shift: isize) -> Option<usize> {
        let position = (self.start + row).checked_add_signed(shift)?;
        (self.partition..self.admitted)
            .contains(&position)
            .then_some(position)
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

/// What an attempt returns. Its rows are places in the match.
struct Outcome {
    /// Has no rows after a failed attempt.
    matched: Match,
    /// By distinct labels of the measure reads.
    rankings: Vec<Ranking>,
    /// By aggregate of the measures.
    foldings: Vec<Folding>,
    /// Absent after a failed attempt.
    number: Option<i64>,
    /// Where the search continues.
    next: usize,
    /// One row stands for the whole attempt.
    whole: bool,
    /// Rows of the match that were passed, and the run of the following one.
    passed: usize,
    run: usize,
    /// The row to return next.
    row: Option<usize>,
}

impl Outcome {
    fn new(
        plan: &PatternPlan,
        matched: Match,
        number: Option<i64>,
        next: usize,
        whole: bool,
    ) -> Self {
        let rankings = plan.rankings.iter();
        Self {
            rankings: rankings
                .map(|labels| Ranking::new(&matched, labels))
                .collect(),
            foldings: plan.folded.iter().map(|_| Folding::default()).collect(),
            matched,
            number,
            next,
            whole,
            passed: 0,
            run: 0,
            row: None,
        }
    }

    /// Finds the row to return next, unless it is known.
    fn find_row(&mut self) -> Option<usize> {
        if self.row.is_none() && self.whole {
            self.whole = false;
            self.passed = self.matched.length;
            self.row = Some(0);
        }
        while self.row.is_none() && self.passed < self.matched.length {
            let runs = &self.matched.runs;
            let end = runs.get(self.run + 1);
            let end = end.map_or(self.matched.length, |run| run.start);
            if runs[self.run].excluded {
                self.passed = end;
            } else {
                self.row = Some(self.passed);
                self.passed += 1;
            }
            self.run += usize::from(self.passed == end);
        }
        self.row
    }

    /// Rows of the match up to the last one that it returns.
    fn returned(&self) -> usize {
        // One row for the whole match stands after its last one.
        if self.passed == self.matched.length {
            return self.passed;
        }
        let mut end = self.matched.length;
        for run in self.matched.runs.iter().rev() {
            if !run.excluded {
                break;
            }
            end = run.start;
        }
        end
    }

    /// By aggregate of the measures, its value for the row to return next.
    fn fold(
        &mut self,
        start: usize,
        source: Option<&mut Source<'_>>,
    ) -> ExecutionResult<Vec<Option<ArrayRef>>> {
        let Some(source) = source.filter(|_| self.number.is_some()) else {
            return Ok(vec![None; self.foldings.len()]);
        };
        let returned = self.returned();
        let plan = source.plan;
        let calls = plan.folded.iter().zip(&mut self.foldings);
        calls
            .map(|((call, ranking), folding)| {
                let ranking = &self.rankings[*ranking];
                let count = |rows: usize| match (call.extent, rows.checked_sub(1)) {
                    (RowPatternExtent::Whole, _) => ranking.count(),
                    (_, Some(row)) => ranking.count_to(row),
                    (_, None) => 0,
                };
                let counts = (count(self.passed), count(returned));
                let value = folding.value(call, (&self.matched, start), ranking, counts, source)?;
                Ok(Some(value))
            })
            .collect()
    }

    /// The row that a measure reads, after its shift.
    fn navigate(&self, plan: &PatternPlan, measure: usize) -> Option<(usize, isize)> {
        // The returned row is the latest one that a running measure sees.
        let current = self.passed.checked_sub(1)?;
        let navigation = &plan.measures[measure].navigation;
        let ranking = &self.rankings[plan.ranked[measure]];
        let count = match navigation.whole_match {
            true => ranking.count(),
            false => ranking.count_to(current),
        };
        let skipped = navigation.skipped as usize;
        let before = match navigation.from_first {
            true => (skipped < count).then_some(skipped),
            false => count.checked_sub(skipped + 1),
        };
        let row = ranking.row(before?)?;
        Some((row, navigation.shift as isize))
    }
}

/// The values of one condition for the rows from `start` on.
struct Truth {
    start: usize,
    values: BooleanArray,
    errors: Vec<RowDataError>,
}

impl Truth {
    fn covers(&self, position: usize) -> bool {
        (self.start..self.start + self.values.len()).contains(&position)
    }
}

/// By output row, the source and the row in it that hold its value.
type Choices = Vec<Option<(usize, usize)>>;

/// Output rows chosen so far. Each row names its source rows, and the values
/// are copied when the page is complete.
struct Page {
    segments: Vec<(usize, Chunk)>,
    /// The input row each output row repeats.
    rows: Choices,
    /// By measure read. An absent position yields NULL. A label name is a row
    /// of the only source `PatternPlan::names`, a match number of `numbers`.
    measures: Vec<Choices>,
    numbers: Vec<i64>,
    /// By aggregate of the measures, its distinct values and, for each row,
    /// which of them it has.
    folded: Vec<(Vec<ArrayRef>, Choices)>,
    extent: OutputExtent,
    layout: Layout,
}

impl Page {
    fn new(schema: &ChunkSchemaRef, plan: &PatternPlan) -> ExecutionResult<Self> {
        Ok(Self {
            segments: Vec::new(),
            rows: Vec::new(),
            measures: vec![Vec::new(); plan.measures.len()],
            folded: vec![Default::default(); plan.folded.len()],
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

    /// Adds the row that the outcome of the current attempt stands at.
    /// `false` leaves the row to the next page.
    fn push(
        &mut self,
        scan: &Scan,
        outcome: &Outcome,
        row: usize,
        folded: Vec<Option<ArrayRef>>,
        rows: &Rows,
        plan: &PatternPlan,
        schema: &ChunkSchemaRef,
        pages: WorkPages,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let source = self.select(rows, scan.start + row)?;
        let mut chosen = Vec::with_capacity(plan.measures.len());
        for (measure, read) in plan.measures.iter().enumerate() {
            let place = || outcome.navigate(plan, measure);
            chosen.push(match read.source {
                RowPatternSource::Input(_) => place()
                    .and_then(|(row, shift)| scan.shifted(row, shift))
                    .map(|position| self.select(rows, position))
                    .transpose()?,
                RowPatternSource::Classifier => place()
                    .and_then(|(row, shift)| row.checked_add_signed(shift))
                    .and_then(|row| outcome.matched.label(row))
                    .map(|label| (0, label.index())),
                RowPatternSource::MatchNumber => outcome.number.map(|_| (0, self.numbers.len())),
            });
        }
        let first = self.extent.rows == 0;
        let mut bytes = 0;
        for (index, slot) in schema.slots().iter().enumerate() {
            let (value, choice) = match plan.column(index) {
                Column::Input(column) => (RowPatternSource::Input(column), Some(source)),
                Column::Measure(measure) => (plan.measures[measure].source, chosen[measure]),
                Column::Folded(call) => {
                    if let Some(array) = &folded[call] {
                        if !self.layout.fits(index, array, 0, first, control)? {
                            return Ok(false);
                        }
                        let ty = slot.field().data_type();
                        bytes += indexed_row_bytes(array, ty, 0, control)?;
                    }
                    continue;
                }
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
        for ((values, choices), value) in self.folded.iter_mut().zip(folded) {
            choices.push(value.map(|value| {
                // Rows often share the value of the row before them.
                if !values.last().is_some_and(|last| Arc::ptr_eq(last, &value)) {
                    values.push(value);
                }
                (values.len() - 1, 0)
            }));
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
        let numbers: ArrayRef = Arc::new(Int64Array::from(self.numbers));
        let mut sources = Vec::with_capacity(self.segments.len());
        for (index, slot) in schema.slots().iter().enumerate() {
            let (value, choices) = match plan.column(index) {
                Column::Input(column) => (Some(RowPatternSource::Input(column)), &self.rows),
                Column::Measure(measure) => {
                    (Some(plan.measures[measure].source), &self.measures[measure])
                }
                Column::Folded(call) => (None, &self.folded[call].1),
            };
            sources.clear();
            match (value, plan.column(index)) {
                (Some(RowPatternSource::Input(column)), _) => {
                    let segments = self.segments.iter();
                    sources.extend(segments.map(|(_, chunk)| Some(&chunk.columns()[column])));
                }
                (Some(RowPatternSource::Classifier), _) => sources.push(Some(&plan.names)),
                (Some(RowPatternSource::MatchNumber), _) => sources.push(Some(&numbers)),
                (None, Column::Folded(call)) => {
                    sources.extend(self.folded[call].0.iter().map(Some))
                }
                (None, _) => {}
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
    /// By label, the last evaluated run of a row-local condition.
    truths: Vec<Option<Truth>>,
    rows: Rows,
    scan: Scan,
    matcher: Matcher,
    /// By aggregate of the conditions, its values in the current attempt.
    attempted: Vec<Attempted>,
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
            // Every known row of the partition comes first, so that conditions
            // can run over many rows at once.
            let exhausted = self.scan.admitted == self.rows.end;
            if !self.scan.closed && !exhausted {
                if ctx.step_work().take(pages.rows(), 1) == 0 {
                    work.finish()?;
                    return Ok((None, false));
                }
                work.step()?;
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
                continue;
            }
            if let Some(outcome) = &mut self.scan.outcome {
                work.step()?;
                let end = self.scan.start + outcome.matched.length;
                let reached = plan.returned.after == 0
                    || outcome.matched.length == 0
                    || self.scan.closed
                    || end.saturating_add(plan.returned.after) <= self.scan.admitted;
                if !reached {
                    work.finish()?;
                    return Ok((self.finish_page(&schema)?, true));
                }
                let Some(row) = outcome.find_row() else {
                    let next = outcome.next;
                    self.restart(next);
                    continue;
                };
                let page = match &mut self.page {
                    Some(page) => page,
                    None => self.page.insert(Page::new(&schema, &plan)?),
                };
                let mut outcome = self.scan.outcome.take().expect("it is still returned");
                let folded = if plan.folded.is_empty() {
                    Vec::new()
                } else {
                    instances(&mut self.instances, &self.program, &plan.roots, &control)?;
                    let source = outcome.number.zip(self.instances.as_mut());
                    let mut source = source.map(|(number, instances)| Source {
                        plan: &plan,
                        rows: &self.rows,
                        instances,
                        control: &control,
                        number,
                    });
                    outcome.fold(self.scan.start, source.as_mut())?
                };
                let pushed = page.push(
                    &self.scan, &outcome, row, folded, &self.rows, &plan, &schema, pages, &control,
                )?;
                if pushed {
                    outcome.row = None;
                }
                self.scan.outcome = Some(outcome);
                if !pushed || page.full(pages) {
                    return Ok((self.finish_page(&schema)?, false));
                }
                continue;
            }
            // An attempt needs its first row before it begins.
            if self.scan.start == self.scan.admitted {
                if exhausted {
                    work.finish()?;
                    return Ok((self.finish_page(&schema)?, true));
                }
                // The next row begins another partition.
                self.scan.closed = false;
                self.scan.matches = 0;
                self.scan.partition = self.scan.admitted;
                self.scan.admitted += 1;
                self.truths.iter_mut().for_each(|truth| *truth = None);
                continue;
            }
            if !self.scan.attempting {
                self.matcher.start(&plan.matcher);
                self.attempted
                    .resize_with(plan.attempted.len(), Attempted::default);
                self.attempted.iter_mut().for_each(Attempted::clear);
                self.scan.attempting = true;
            }
            let position = self.scan.start + self.matcher.length();
            let present = position < self.scan.admitted;
            let next = if !self.matcher.is_expanded() {
                let known = present || self.scan.closed || !plan.matcher.needs_end();
                known.then_some(Next::Expand)
            } else if self.matcher.is_done() || (!present && self.scan.closed) {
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
                        let outcome = Outcome::new(&plan, matched, number, next, whole);
                        self.scan.outcome = Some(outcome);
                    }
                    None if plan.output.shows_unmatched() && start >= self.scan.covered => {
                        let outcome = Outcome::new(&plan, Match::default(), None, start + 1, true);
                        self.scan.outcome = Some(outcome);
                    }
                    None => self.restart(start + 1),
                }
                continue;
            } else {
                let end = (position + 1).saturating_add(plan.tested.after);
                (present && self.scan.reaches(end)).then_some(Next::Test)
            };
            let Some(next) = next else {
                work.finish()?;
                return Ok((self.finish_page(&schema)?, true));
            };
            if ctx.step_work().take(pages.rows(), 1) == 0 {
                work.finish()?;
                return Ok((None, false));
            }
            work.step()?;
            match next {
                Next::Expand => {
                    let at_start = self.scan.start == self.scan.partition;
                    let program = &plan.matcher;
                    self.matcher
                        .expand(program, at_start, !present, &mut work)?;
                }
                Next::Test => self.test(position)?,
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
        let before = self.plan.tested.before.max(self.plan.returned.before);
        let kept = start.saturating_sub(before).max(self.scan.partition);
        self.rows.release(kept);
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
                self.truths.resize_with(plan.conditions.len(), || None);
                let known = self.truths[label.index()].take();
                let truth = match known {
                    Some(truth) if truth.covers(position) => truth,
                    _ => self.evaluate_run(condition, position)?,
                };
                let truth = self.truths[label.index()].insert(truth);
                let row = position - truth.start;
                match Self::answer(&self.control, condition, truth, row) {
                    Ok(answer) => threads.iter().for_each(|it| settle(*it, Ok(answer))),
                    error => settle(first, error),
                }
            } else {
                let columns = self.gather(condition, &threads)?;
                let truth = self.evaluate(condition, columns, threads.len(), 0)?;
                for (row, thread) in threads.iter().enumerate() {
                    let answer = Self::answer(&self.control, condition, &truth, row);
                    settle(*thread, answer);
                }
            }
        }
        if let Some((_, error)) = failure {
            return Err(error);
        }
        self.matcher.accept(&plan.matcher, &accepted);
        for ((_, fact), attempted) in plan.attempted.iter().zip(&mut self.attempted) {
            if let Some(fact) = fact {
                attempted.prune(&self.matcher, &plan.matcher, *fact);
            }
        }
        Ok(())
    }

    /// Evaluates a row-local condition for `position` and as many of the rows
    /// after it as are at hand.
    fn evaluate_run(&mut self, condition: &Condition, position: usize) -> ExecutionResult<Truth> {
        let (segment, row) = self.rows.locate(position)?;
        let chunk = &self.rows.segments[segment].chunk;
        let shifted = condition.reads.iter().any(|read| read.shift != 0);
        let mut count = chunk.len() - row;
        if shifted {
            // Rows of other partitions have other neighbours.
            let after = if self.scan.closed {
                0
            } else {
                condition.margins.after
            };
            count = count.min(self.scan.admitted - after - position);
        }
        let first = position - self.scan.start;
        let mut columns = Vec::with_capacity(condition.reads.len());
        for read in &condition.reads {
            let RowPatternSource::Input(column) = read.source else {
                return Err(binding_failure("row pattern condition is not row-local"));
            };
            columns.push(if read.shift == 0 {
                chunk.columns()[column].slice(row, count)
            } else {
                let rows = first..first + count;
                let choices = rows
                    .map(|row| self.scan.shifted(row, read.shift))
                    .map(|position| position.map(|it| self.rows.locate(it)).transpose())
                    .collect::<ExecutionResult<Vec<_>>>()?;
                self.choose_read(read, &choices)?
            });
        }
        self.evaluate(condition, columns, count, position)
    }

    /// The values that a condition reads, one row for each thread.
    fn gather(
        &mut self,
        condition: &Condition,
        threads: &[usize],
    ) -> ExecutionResult<Vec<ArrayRef>> {
        let plan = Arc::clone(&self.plan);
        let program = &plan.matcher;
        let mut columns = Vec::with_capacity(condition.ordinals.len());
        for read in &condition.reads {
            let mut choices = Vec::with_capacity(threads.len());
            for thread in threads {
                let row = || self.matcher.row(program, *thread, read.place);
                choices.push(match read.source {
                    RowPatternSource::Input(_) => row()
                        .and_then(|row| self.scan.shifted(row, read.shift))
                        .map(|position| self.rows.locate(position))
                        .transpose()?,
                    RowPatternSource::Classifier => row()
                        .and_then(|row| row.checked_add_signed(read.shift))
                        .and_then(|row| self.matcher.label(program, *thread, row))
                        .map(|label| (0, label.index())),
                    RowPatternSource::MatchNumber => Some((0, 0)),
                });
            }
            columns.push(self.choose_read(read, &choices)?);
        }
        if condition.calls.is_empty() {
            return Ok(columns);
        }
        let control = &self.control;
        instances(&mut self.instances, &self.program, &plan.roots, control)?;
        let mut source = Source {
            plan: &plan,
            rows: &self.rows,
            instances: self
                .instances
                .as_mut()
                .expect("instances were just prepared"),
            control,
            number: self.scan.next_number(),
        };
        let ordinals = &condition.ordinals[condition.reads.len()..];
        for (ordinal, index) in ordinals.iter().zip(&condition.calls) {
            let (call, fact) = &plan.attempted[*index];
            let fact = fact.ok_or_else(|| binding_failure("row pattern fact is absent"))?;
            let selections = threads
                .iter()
                .map(|thread| self.matcher.selection(program, *thread, fact))
                .collect::<Vec<_>>();
            columns.push(self.attempted[*index].values(
                call,
                plan.reads_schema.field(*ordinal).data_type(),
                &selections,
                (&self.matcher, self.scan.start),
                &mut source,
            )?);
        }
        Ok(columns)
    }

    fn choose_read(
        &self,
        read: &ConditionRead,
        choices: &[Option<(usize, usize)>],
    ) -> ExecutionResult<ArrayRef> {
        choose(
            read.source,
            self.plan.reads_schema.field(read.ordinal).data_type(),
            choices,
            &self.rows,
            &self.plan.names,
            self.scan.next_number(),
            &self.control,
        )
    }

    /// Only a tested row can raise the error its condition met.
    fn answer(
        control: &RuntimeKernelControl,
        condition: &Condition,
        truth: &Truth,
        row: usize,
    ) -> ExecutionResult<bool> {
        if let Ok(error) = truth
            .errors
            .binary_search_by_key(&row, RowDataError::selected_ordinal)
        {
            let error = RequiredExpressionRowError::try_new(
                condition.root.root,
                Selection::all(truth.values.len()),
                truth.errors[error].clone(),
            )?;
            return Err(control.project_required_failure(error.into()));
        }
        Ok(truth.values.is_valid(row) && truth.values.value(row))
    }

    fn evaluate(
        &mut self,
        condition: &Condition,
        columns: Vec<ArrayRef>,
        rows: usize,
        start: usize,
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
        let ordinals = condition.ordinals.iter().copied();
        let batch = projected(declared, ordinals, columns, rows)?;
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
            start,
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
        self.truths = Vec::new();
        self.matcher = Matcher::default();
        self.attempted = Vec::new();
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
