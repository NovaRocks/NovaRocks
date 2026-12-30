//! Aggregates over rows of one match.
//!
//! An argument is evaluated only for a row that its call takes in, with the
//! name that the match gives to the row. A measure folds the rows of the found
//! match once and follows the returned rows. A condition sees a different
//! selection of rows in every thread. Threads share the selections they have
//! in common, and so the value of each selection is computed once.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use novarocks_expression::{
    CompiledExpressionInstance, EvaluationBatch, EvaluationInput, InputColumnProjection,
};
use novarocks_functions::control_values::assemble_indexed_values_in;
use novarocks_functions::{
    AggregateStateAllocator, EvaluatedArgument, KernelDiagnostic, KernelFailure,
    OwnedAggregateState, PreparedAggregateHandle, SelectedAggregateUpdateInput, Selection,
};
use novarocks_local_program::{
    LocalProgram, LocalRowPatternCall, ProgramCallSite, ProgramNodeId, ProgramRootRef,
    ProgramStateTemplate,
};
use novarocks_scalar_types::{
    FunctionValueType, RowPatternExtent, RowPatternLabel, RowPatternSource,
    ValueTypeStorageLifetime,
};

use super::matcher::{ABSENT, Match, Matcher, Program, Ranking};
use super::{PatternPlan, Read, Rows, binding_failure, choose, projected};
use crate::exec::operators::compiled_expression::{
    RuntimeKernelControl, evaluate_rows, root_value_type,
};
use crate::exec::operators::compiled_window::output_batch::invalid_batch;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

/// Rows whose arguments are evaluated together.
const BLOCK: usize = 1024;

/// One aggregate over rows of a match.
pub(super) struct Call {
    handle: PreparedAggregateHandle,
    pub labels: Box<[RowPatternLabel]>,
    pub extent: RowPatternExtent,
    /// Its arguments among the roots of the operator.
    roots: Range<usize>,
    types: Vec<FunctionValueType>,
    /// The only channels its arguments read, in ascending order.
    channels: Vec<(usize, RowPatternSource<usize>)>,
    projection: Arc<InputColumnProjection>,
}

impl Call {
    /// `ordinal` is the place of the call in its node. Its arguments join
    /// `roots`.
    pub(super) fn bind(
        program: &LocalProgram,
        node: ProgramNodeId,
        ordinal: usize,
        call: &LocalRowPatternCall,
        rows: &[Read],
        roots: &mut Vec<ProgramRootRef>,
    ) -> ExecutionResult<Self> {
        let site = ProgramCallSite::Aggregate {
            node,
            call: novarocks_local_program::checked_program_ordinal(ordinal)
                .map_err(ExecutionFailure::from_domain)?,
        };
        let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
        else {
            return Err(binding_failure("row pattern aggregate is not prepared"));
        };
        let arguments = &call.call.inputs;
        let contract = kernel.contract();
        if arguments.len() != contract.logical_argument_types().len()
            || !contract.phase().consumes_logical_arguments()
        {
            return Err(binding_failure(
                "row pattern aggregate differs from its arguments",
            ));
        }
        let mut types = Vec::with_capacity(arguments.len());
        let mut ordinals = Vec::new();
        for root in arguments {
            types.push(root_value_type(program, *root).map_err(ExecutionFailure::from_domain)?);
            let unit = program
                .unit(root.unit)
                .ok_or_else(|| binding_failure("row pattern argument is absent"))?;
            ordinals.extend(
                unit.root_inputs(root.root)
                    .map(|input| input.ordinal as usize),
            );
        }
        ordinals.sort_unstable();
        ordinals.dedup();
        let channels = ordinals.iter().map(|ordinal| {
            let read = rows
                .get(*ordinal)
                .ok_or_else(|| binding_failure("row pattern argument reads an absent channel"))?;
            Ok((*ordinal, read.source))
        });
        let channels = channels.collect::<ExecutionResult<Vec<_>>>()?;
        let first = roots.len();
        roots.extend_from_slice(arguments);
        Ok(Self {
            handle: kernel.clone(),
            labels: call.fold.labels.clone(),
            extent: call.fold.extent,
            roots: first..roots.len(),
            types,
            channels,
            projection: Arc::new(InputColumnProjection::from_owned(
                ordinals,
                ValueTypeStorageLifetime::pure(),
            )),
        })
    }

    /// Whether an argument depends on the names of the rows.
    pub(super) fn reads_names(&self) -> bool {
        let mut channels = self.channels.iter();
        channels.any(|(_, source)| *source == RowPatternSource::Classifier)
    }

    fn state(&self, control: &RuntimeKernelControl) -> ExecutionResult<OwnedAggregateState> {
        let host: Arc<dyn AggregateStateAllocator> = control.state_host();
        let state = OwnedAggregateState::try_new(self.handle.clone(), host, control)?;
        Ok(state)
    }

    /// Folds some rows of evaluated arguments.
    fn fold(
        &self,
        state: &mut OwnedAggregateState,
        arguments: &[ArrayRef],
        rows: Range<usize>,
        length: usize,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<()> {
        let mapping = vec![0; rows.len()];
        let rows = rows.collect::<Vec<_>>();
        let selection = Selection::try_sparse(length, &rows)
            .map_err(|_| invalid_batch("row pattern folds a row that has no argument"))?;
        let arguments = arguments
            .iter()
            .map(EvaluatedArgument::Column)
            .collect::<Vec<_>>();
        let input = SelectedAggregateUpdateInput::try_new_with_typed_source_lookup(
            self.handle.contract().as_ref(),
            selection,
            &arguments,
            &[],
            |ordinal| {
                self.types.get(ordinal).ok_or_else(|| {
                    KernelFailure::InvalidProgram(KernelDiagnostic::new(
                        "row pattern argument has no type",
                    ))
                })
            },
            |ordinal| self.handle.argument_encoding(ordinal),
            control,
        )?;
        let mut frame = state.prepare_update_batch_evaluation(&mapping, input, control)?;
        frame.run(control)?;
        Ok(())
    }
}

/// Where arguments come from.
pub(super) struct Source<'a> {
    pub plan: &'a PatternPlan,
    pub rows: &'a Rows,
    pub instances: &'a mut [CompiledExpressionInstance],
    pub control: &'a RuntimeKernelControl,
    /// The number of the match.
    pub number: i64,
}

impl Source<'_> {
    /// The arguments of one call for input rows with these labels.
    fn arguments(
        &mut self,
        call: &Call,
        rows: &[(usize, RowPatternLabel)],
    ) -> ExecutionResult<Vec<ArrayRef>> {
        let declared = &self.plan.rows_schema;
        let mut columns = Vec::with_capacity(call.channels.len());
        for (ordinal, source) in &call.channels {
            let choices = rows.iter().map(|(position, label)| match source {
                RowPatternSource::Input(_) => self.rows.locate(*position).map(Some),
                RowPatternSource::Classifier => Ok(Some((0, label.index()))),
                RowPatternSource::MatchNumber => Ok(Some((0, 0))),
            });
            columns.push(choose(
                *source,
                declared.field(*ordinal).data_type(),
                &choices.collect::<ExecutionResult<Vec<_>>>()?,
                self.rows,
                &self.plan.names,
                self.number,
                self.control,
            )?);
        }
        let ordinals = call.channels.iter().map(|(ordinal, _)| *ordinal);
        let batch = projected(declared, ordinals, columns, rows.len())?;
        // Both sides come from the same checked read, whose complete type the
        // program has already verified.
        let input = EvaluationInput::try_projected_observed(
            &batch,
            declared,
            &call.projection,
            None,
            self.control,
            |_, _| Ok(true),
        )?;
        let input = EvaluationBatch::new(input);
        let selection = Selection::all(rows.len());
        let roots = call.roots.clone();
        roots
            .map(|root| {
                let site = self.plan.roots[root];
                let instance = &mut self.instances[root];
                evaluate_rows(instance, site, &input, selection, self.control)
            })
            .collect()
    }
}

/// The arguments of consecutive rows of a selection.
struct Block {
    first: usize,
    length: usize,
    arguments: Vec<ArrayRef>,
}

/// One aggregate over the rows of a found match that has not returned all of
/// its rows yet.
#[derive(Default)]
pub(super) struct Folding {
    state: Option<OwnedAggregateState>,
    /// Selected rows in the state.
    folded: usize,
    /// Their value, once it was needed.
    value: Option<ArrayRef>,
    block: Option<Block>,
}

impl Folding {
    /// The value over the first `count` selected rows, which never decrease.
    /// The match returns no value over more than `limit` rows.
    pub(super) fn value(
        &mut self,
        call: &Call,
        (matched, start): (&Match, usize),
        ranking: &Ranking,
        (count, limit): (usize, usize),
        source: &mut Source<'_>,
    ) -> ExecutionResult<ArrayRef> {
        if self.folded == count
            && let Some(value) = &self.value
        {
            return Ok(Arc::clone(value));
        }
        let state = match &mut self.state {
            Some(state) => state,
            None => self.state.insert(call.state(source.control)?),
        };
        while self.folded < count {
            let known = self.block.take();
            let known = known.filter(|block| self.folded < block.first + block.length);
            let block = match known {
                Some(block) => block,
                None => {
                    let first = self.folded;
                    let rows = first..limit.max(count).min(first + BLOCK);
                    let rows = rows.filter_map(|before| {
                        let row = ranking.row(before)?;
                        Some((start + row, matched.label(row)?))
                    });
                    let rows = rows.collect::<Vec<_>>();
                    Block {
                        first,
                        length: rows.len(),
                        arguments: source.arguments(call, &rows)?,
                    }
                }
            };
            let first = self.folded - block.first;
            let end = (count - block.first).min(block.length);
            if first == end {
                return Err(invalid_batch("row pattern folds an absent row").into());
            }
            call.fold(
                state,
                &block.arguments,
                first..end,
                block.length,
                source.control,
            )?;
            self.folded += end - first;
            self.block = Some(block);
        }
        let value = state.emit_evaluation(1, source.control)?;
        Ok(Arc::clone(self.value.insert(value)))
    }
}

/// What is known about one selection.
struct Known {
    value: ArrayRef,
    /// Absent once a longer selection took it over.
    state: Option<OwnedAggregateState>,
}

/// One aggregate over the selections of the threads of an attempt.
#[derive(Default)]
pub(super) struct Attempted {
    known: HashMap<usize, Known>,
    /// The arguments of the row that was folded alone most recently. Threads
    /// that differ in earlier rows usually add the same one.
    latest: Option<((usize, RowPatternLabel), Vec<ArrayRef>)>,
    /// Selections that the last removal left.
    kept: usize,
}

impl Attempted {
    pub(super) fn clear(&mut self) {
        self.known.clear();
        self.latest = None;
        self.kept = 0;
    }

    /// The values of these selections, in their order. The attempt begins at
    /// the input row `start`.
    pub(super) fn values(
        &mut self,
        call: &Call,
        declared: &DataType,
        selections: &[usize],
        (matcher, start): (&Matcher, usize),
        source: &mut Source<'_>,
    ) -> ExecutionResult<ArrayRef> {
        let mut distinct = selections.to_vec();
        // A selection comes after every one that it extends.
        distinct.sort_unstable();
        distinct.dedup();
        for selection in &distinct {
            if !self.known.contains_key(selection) {
                let known = self.fold(call, *selection, matcher, start, source)?;
                self.known.insert(*selection, known);
            }
        }
        if let [selection] = selections {
            return Ok(Arc::clone(&self.known[selection].value));
        }
        let sources = distinct
            .iter()
            .map(|selection| Some(&self.known[selection].value))
            .collect::<Vec<_>>();
        let choices = selections
            .iter()
            .map(|selection| Some((distinct.partition_point(|it| it < selection), 0)))
            .collect::<Vec<_>>();
        let values = assemble_indexed_values_in(
            declared,
            &sources,
            &choices,
            source.control.state_host(),
            source.control,
        )?;
        Ok(values)
    }

    fn fold(
        &mut self,
        call: &Call,
        selection: usize,
        matcher: &Matcher,
        start: usize,
        source: &mut Source<'_>,
    ) -> ExecutionResult<Known> {
        let mut rows = Vec::new();
        let ancestor = self.nearest(selection, matcher, |row, label| {
            rows.push((start + row, label));
        });
        rows.reverse();
        let known = self.known.get_mut(&ancestor);
        let mut state = match known.filter(|known| known.state.is_some()) {
            None => call.state(source.control)?,
            Some(known) => {
                let state = known.state.as_ref().expect("it was just found");
                match state.try_fork(source.control)? {
                    Some(state) => state,
                    None => known.state.take().expect("it was just found"),
                }
            }
        };
        for rows in rows.chunks(BLOCK) {
            let single = match rows {
                [row] => Some(*row),
                _ => None,
            };
            let arguments = match self.latest.take() {
                Some((row, arguments)) if single == Some(row) => arguments,
                _ => source.arguments(call, rows)?,
            };
            call.fold(
                &mut state,
                &arguments,
                0..rows.len(),
                rows.len(),
                source.control,
            )?;
            self.latest = single.map(|row| (row, arguments));
        }
        Ok(Known {
            value: state.emit_evaluation(1, source.control)?,
            state: Some(state),
        })
    }

    /// The longest part of a selection that still has its state. The rows
    /// after it are visited from the latest one back.
    fn nearest(
        &self,
        mut selection: usize,
        matcher: &Matcher,
        mut visit: impl FnMut(usize, RowPatternLabel),
    ) -> usize {
        let has_state = |it: usize| self.known.get(&it).is_some_and(|it| it.state.is_some());
        while !has_state(selection) {
            let Some(selected) = matcher.selected(selection) else {
                return ABSENT;
            };
            visit(selected.row, selected.label);
            selection = selected.before;
        }
        selection
    }

    /// Forgets what no thread can still need, once that is most of it.
    pub(super) fn prune(&mut self, matcher: &Matcher, program: &Program, fact: usize) {
        if self.known.len() <= BLOCK.max(2 * self.kept) {
            return;
        }
        let mut needed = HashSet::new();
        for selection in matcher.held(program, fact) {
            if needed.insert(selection) {
                needed.insert(self.nearest(selection, matcher, |_, _| {}));
            }
        }
        self.known.retain(|selection, _| needed.contains(selection));
        self.kept = self.known.len();
    }
}
